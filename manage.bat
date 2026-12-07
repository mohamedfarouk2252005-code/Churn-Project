@echo off
setlocal

rem Launch the Bash management console using Git for Windows.
set "BASH_EXE="

if exist "%ProgramFiles%\Git\bin\bash.exe" set "BASH_EXE=%ProgramFiles%\Git\bin\bash.exe"
if not defined BASH_EXE if exist "%LocalAppData%\Programs\Git\bin\bash.exe" set "BASH_EXE=%LocalAppData%\Programs\Git\bin\bash.exe"
if not defined BASH_EXE if exist "%ProgramFiles(x86)%\Git\bin\bash.exe" set "BASH_EXE=%ProgramFiles(x86)%\Git\bin\bash.exe"

if not defined BASH_EXE (
    for /f "delims=" %%G in ('where.exe git 2^>nul') do (
        for %%I in ("%%G") do set "GIT_CMD_DIR=%%~dpI"
        goto :found_git
    )
)

:found_git
if not defined BASH_EXE if defined GIT_CMD_DIR (
    for %%I in ("%GIT_CMD_DIR%..") do set "GIT_ROOT=%%~fI"
    if exist "%GIT_ROOT%\bin\bash.exe" set "BASH_EXE=%GIT_ROOT%\bin\bash.exe"
)

if not defined BASH_EXE (
    echo [ERROR] Git Bash was not found.
    echo Install Git for Windows, then reopen the VS Code terminal.
    echo https://git-scm.com/download/win
    exit /b 1
)

"%BASH_EXE%" --login "%~dp0manage.sh" %*
exit /b %ERRORLEVEL%
