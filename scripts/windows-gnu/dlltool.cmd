@echo off
rem Stand-in for binutils dlltool on the Windows GNU toolchain. rustc calls it
rem for crates that use raw-dylib (windows-sys 0.61, getrandom 0.4) as:
rem   dlltool -d <file.def> -D <name.dll> -l <out.lib> -m i386:x86-64 -f --64 ...
rem It builds the import library with the rust-lld that ships with the toolchain, so
rem no MinGW binutils (dlltool + as) are needed. See docs/DECISIONS.md D-010.
setlocal EnableExtensions
set "DEF="
set "OUT="
set "DLL="
:parse
if "%~1"=="" goto run
if "%~1"=="-d" (set "DEF=%~2" & shift & shift & goto parse)
if "%~1"=="-l" (set "OUT=%~2" & shift & shift & goto parse)
if "%~1"=="-D" (set "DLL=%~2" & shift & shift & goto parse)
shift
goto parse
:run
if "%DEF%"=="" (echo dlltool.cmd: missing -d ^<def file^> 1>&2 & exit /b 2)
if "%OUT%"=="" (echo dlltool.cmd: missing -l ^<output lib^> 1>&2 & exit /b 2)
if "%DLL%"=="" (echo dlltool.cmd: missing -D ^<dll name^> 1>&2 & exit /b 2)
where rustc >nul 2>nul || set "PATH=%USERPROFILE%\.cargo\bin;%PATH%"
for /f "delims=" %%i in ('rustc --print sysroot') do set "SYSROOT=%%i"
set "LLD=%SYSROOT%\lib\rustlib\x86_64-pc-windows-gnu\bin\rust-lld.exe"
if not exist "%LLD%" (echo dlltool.cmd: rust-lld not found at "%LLD%" 1>&2 & exit /b 2)
rem The .def from rustc has no LIBRARY line (binutils takes the DLL name from -D).
> "%DEF%.lld" echo LIBRARY "%DLL%"
type "%DEF%" >> "%DEF%.lld"
"%LLD%" -flavor link /lib /machine:x64 "/def:%DEF%.lld" "/out:%OUT%"
exit /b %ERRORLEVEL%
