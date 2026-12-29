@echo off
setlocal
set "ROOT=%~dp0"
if "%ROOT:~-1%"=="\" set "ROOT=%ROOT:~0,-1%"
set "PYTHONPATH=%ROOT%\src;%PYTHONPATH%"
set "PY=%NPU_POOL_PYTHON%"
if not defined PY set "PY=python"
set "CMD=%~1"
if "%CMD%"=="" set "CMD=start"
if /i "%CMD%"=="start" goto run
if /i "%CMD%"=="status" goto run
if /i "%CMD%"=="stop" goto run
echo usage: start-service.bat [start^|status^|stop]
exit /b 2
:run
%PY% -m npu_pool.tools.service_ctl %CMD%
exit /b %errorlevel%
