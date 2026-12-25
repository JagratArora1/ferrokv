//! End-to-end tests with a real Redis client (the `redis` crate) against an
//! in-process server on an ephemeral port.

// clippy.toml allows unwrap only inside #[test] functions, not their helpers.
#![allow(clippy::unwrap_used)]

mod common;

use std::collections::HashMap;
use std::time::Duration;

use common::TestServer;
use redis::aio::MultiplexedConnection;
use redis::{RedisResult, Value, cmd, pipe};

async fn connect(server: &TestServer, query: &str) -> MultiplexedConnection {
    let url = format!("redis://{}/{query}", server.addr);
    let client = redis::Client::open(url).unwrap();
    client.get_multiplexed_async_connection().await.unwrap()
}

/// Runs a command written as a space-separated line.
async fn run(con: &mut MultiplexedConnection, line: &str) -> RedisResult<Value> {
    let mut args = line.split(' ');
    let mut command = cmd(args.next().unwrap());
    for arg in args {
        command.arg(arg);
    }
    command.query_async(con).await
}

fn bulk(text: &str) -> Value {
    Value::BulkString(text.as_bytes().to_vec())
}

fn simple(text: &str) -> Value {
    Value::SimpleString(text.into())
}

#[tokio::test]
async fn every_data_command() {
    let server = TestServer::start().await;
    let mut con = connect(&server, "").await;
    let max = i64::MAX;
    let script = [
        ("PING", simple("PONG")),
        ("PING hi", bulk("hi")),
        ("ECHO hi", bulk("hi")),
        ("GET k", Value::Nil),
        ("SET k v", Value::Okay),
        ("GET k", bulk("v")),
        ("SET k w NX", Value::Nil),
        ("SET k w XX GET", bulk("v")),
        ("SET fresh x XX", Value::Nil),
        ("SET fresh x NX GET", Value::Nil),
        ("GET fresh", bulk("x")),
        ("EXISTS k fresh k nope", Value::Int(3)),
        ("DEL k fresh nope", Value::Int(2)),
        ("EXISTS k", Value::Int(0)),
        ("INCR n", Value::Int(1)),
        ("INCRBY n 41", Value::Int(42)),
        ("DECR n", Value::Int(41)),
        ("DECRBY n 50", Value::Int(-9)),
        ("GET n", bulk("-9")),
        ("MSET a 1 b 2", Value::Okay),
        (
            "MGET a nope b",
            Value::Array(vec![bulk("1"), Value::Nil, bulk("2")]),
        ),
        ("TTL nope", Value::Int(-2)),
        ("PTTL a", Value::Int(-1)),
        ("EXPIRE nope 5", Value::Int(0)),
        ("EXPIRE a 100", Value::Int(1)),
        ("TTL a", Value::Int(100)),
        ("INCR a", Value::Int(2)),
        ("TTL a", Value::Int(100)),
        ("PERSIST a", Value::Int(1)),
        ("PERSIST a", Value::Int(0)),
        ("TTL a", Value::Int(-1)),
        ("SET a 1 EX 50", Value::Okay),
        ("TTL a", Value::Int(50)),
        ("SET a 1", Value::Okay),
        ("TTL a", Value::Int(-1)),
        ("PEXPIRE a 0", Value::Int(1)),
        ("GET a", Value::Nil),
    ];
    for (line, expected) in script {
        assert_eq!(run(&mut con, line).await, Ok(expected), "{line}");
    }
    let near_max = format!("SET n {max}");
    assert_eq!(run(&mut con, &near_max).await, Ok(Value::Okay));

    // Arbitrary bytes and the empty string are values like any other.
    let binary: Vec<u8> = (0..=255).collect();
    for value in [binary, Vec::new()] {
        let () = cmd("SET")
            .arg("bin")
            .arg(&value)
            .query_async(&mut con)
            .await
            .unwrap();
        let back: Vec<u8> = cmd("GET").arg("bin").query_async(&mut con).await.unwrap();
        assert_eq!(back, value);
    }
    server.stop().await;
}

#[tokio::test]
async fn error_replies() {
    let server = TestServer::start().await;
    let mut con = connect(&server, "").await;
    run(&mut con, "SET text abc").await.unwrap();
    run(&mut con, &format!("SET max {}", i64::MAX))
        .await
        .unwrap();
    let not_an_integer = "value is not an integer or out of range";
    let cases = [
        ("INCR text", not_an_integer),
        ("INCRBY max x", not_an_integer),
        ("INCR max", "increment or decrement would overflow"),
        ("GET", "wrong number of arguments for 'get' command"),
        ("SET k v EX 0", "invalid expire time in 'set' command"),
        ("SET k v NX XX", "syntax error"),
        (
            "NOPE x",
            "unknown command 'NOPE', with args beginning with: 'x' ",
        ),
        ("SELECT 1", "DB index is out of range"),
    ];
    for (line, detail) in cases {
        let error = run(&mut con, line).await.unwrap_err();
        assert_eq!(error.code(), Some("ERR"), "{line}");
        assert_eq!(error.detail().map(str::trim), Some(detail.trim()), "{line}");
    }
    // The connection and the values are unharmed.
    assert_eq!(run(&mut con, "GET text").await, Ok(bulk("abc")));
    server.stop().await;
}

#[tokio::test]
async fn keys_expire() {
    let server = TestServer::start().await;
    let mut con = connect(&server, "").await;
    run(&mut con, "SET short v PX 40").await.unwrap();
    run(&mut con, "SET long v PX 60000").await.unwrap();
    run(&mut con, "SET n 5").await.unwrap();
    run(&mut con, "PEXPIRE n 40").await.unwrap();
    let Ok(Value::Int(left)) = run(&mut con, "PTTL long").await else {
        panic!("PTTL did not return an integer");
    };
    assert!((1..=60_000).contains(&left));
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(run(&mut con, "GET short").await, Ok(Value::Nil));
    assert_eq!(run(&mut con, "PTTL short").await, Ok(Value::Int(-2)));
    assert_eq!(run(&mut con, "SET short w NX").await, Ok(Value::Okay));
    // An expired counter starts again from zero and has no TTL.
    assert_eq!(run(&mut con, "INCR n").await, Ok(Value::Int(1)));
    assert_eq!(run(&mut con, "TTL n").await, Ok(Value::Int(-1)));
    assert_eq!(run(&mut con, "GET long").await, Ok(bulk("v")));
    server.stop().await;
}

#[tokio::test]
async fn a_pipeline_of_1000_commands_replies_in_order() {
    let server = TestServer::start().await;
    let mut con = connect(&server, "").await;
    let mut pipeline = pipe();
    let mut expected = Vec::new();
    // Alternating kinds: a read must see the write just before it.
    for i in 0..250 {
        pipeline.cmd("SET").arg("k").arg(i);
        expected.push(Value::Okay);
        pipeline.cmd("GET").arg("k");
        expected.push(bulk(&i.to_string()));
        pipeline.cmd("INCR").arg("n");
        expected.push(Value::Int(i + 1));
        pipeline.cmd("ECHO").arg(i);
        expected.push(bulk(&i.to_string()));
    }
    let replies: Vec<Value> = pipeline.query_async(&mut con).await.unwrap();
    assert_eq!(replies.len(), 1000);
    assert_eq!(replies, expected);
    server.stop().await;
}

#[tokio::test]
async fn connection_commands_in_resp2_and_resp3() {
    let server = TestServer::start().await;
    for (query, proto) in [("", 2), ("?protocol=resp3", 3)] {
        let mut con = connect(&server, query).await;
        let hello: HashMap<String, Value> = cmd("HELLO").query_async(&mut con).await.unwrap();
        assert_eq!(hello["proto"], Value::Int(proto));
        assert_eq!(hello["role"], bulk("master"));

        assert_eq!(run(&mut con, "CLIENT GETNAME").await, Ok(Value::Nil));
        assert_eq!(run(&mut con, "CLIENT SETNAME me").await, Ok(Value::Okay));
        assert_eq!(run(&mut con, "CLIENT GETNAME").await, Ok(bulk("me")));
        assert_eq!(run(&mut con, "SELECT 0").await, Ok(Value::Okay));
        assert_eq!(run(&mut con, "GET nope").await, Ok(Value::Nil));

        let docs: HashMap<String, HashMap<String, String>> = cmd("COMMAND")
            .arg("DOCS")
            .arg("get")
            .arg("nope")
            .query_async(&mut con)
            .await
            .unwrap();
        assert_eq!(docs.len(), 1);
        assert_eq!(docs["get"]["group"], "string");
        let count: usize = cmd("COMMAND")
            .arg("COUNT")
            .query_async(&mut con)
            .await
            .unwrap();
        let all: Vec<Value> = cmd("COMMAND").query_async(&mut con).await.unwrap();
        assert_eq!(all.len(), count);

        run(&mut con, "SET k v").await.unwrap();
        let info: redis::InfoDict = cmd("INFO").query_async(&mut con).await.unwrap();
        assert_eq!(info.get("tcp_port"), Some(server.addr.port()));
        assert_eq!(
            info.get("db0"),
            Some("keys=1,expires=0,avg_ttl=0".to_owned())
        );
        let only: String = cmd("INFO")
            .arg("server")
            .query_async(&mut con)
            .await
            .unwrap();
        assert!(only.starts_with("# Server\r\n") && !only.contains("# Clients"));
    }
    server.stop().await;
}

#[tokio::test]
async fn concurrent_clients_do_not_lose_increments() {
    let server = TestServer::start().await;
    let mut clients = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let mut con = connect(&server, "").await;
        clients.spawn(async move {
            for _ in 0..100 {
                run(&mut con, "INCR n").await.unwrap();
            }
        });
    }
    while let Some(done) = clients.join_next().await {
        done.unwrap();
    }
    let mut con = connect(&server, "").await;
    assert_eq!(run(&mut con, "GET n").await, Ok(bulk("800")));
    server.stop().await;
}
