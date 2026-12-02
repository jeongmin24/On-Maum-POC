@echo off
setlocal EnableExtensions DisableDelayedExpansion

rem Usage: replay-multi-house.cmd [maxRecords] [speedMultiplier]
set "MAX_RECORDS=%~1"
if not defined MAX_RECORDS set "MAX_RECORDS=10000"
set "SPEED_MULTIPLIER=%~2"
if not defined SPEED_MULTIPLIER set "SPEED_MULTIPLIER=100"
set "API_URL=http://localhost:8080/api/replays"

rem The fileName is ASCII-only JSON. The \uXXXX escapes prevent Korean path
rem characters from being corrupted by a Windows console code page.
call :start_replay 022
if errorlevel 1 exit /b 1
call :start_replay 023
if errorlevel 1 exit /b 1
call :start_replay 026
if errorlevel 1 exit /b 1

echo.
echo All replay requests were accepted.
echo Each response above includes a runId. Check it at:
echo   http://localhost:8080/api/replays/{runId}
exit /b 0

:start_replay
set "HOUSE_NO=%~1"
set "HOUSE_ID=H%HOUSE_NO%"
set "JSON_FILE=%TEMP%\nilm-replay-%HOUSE_ID%-%RANDOM%.json"

> "%JSON_FILE%" echo {"fileName":"3.\uac1c\ubc29\ub370\uc774\ud130/1.\ub370\uc774\ud130/Validation/01.\uc6d0\ucc9c\ub370\uc774\ud130/house_%HOUSE_NO%/ch01/H%HOUSE_NO%_ch01_20231030.csv","houseId":"%HOUSE_ID%","speedMultiplier":%SPEED_MULTIPLIER%,"maxRecords":%MAX_RECORDS%}

echo Starting %HOUSE_ID%...
curl.exe -sS --fail-with-body -X POST "%API_URL%" -H "Content-Type: application/json" --data-binary "@%JSON_FILE%"
set "CURL_EXIT=%ERRORLEVEL%"
del "%JSON_FILE%" >nul 2>nul

if not "%CURL_EXIT%"=="0" (
  echo.
  echo Failed to start %HOUSE_ID%. See the server response above.
  exit /b %CURL_EXIT%
)
echo.
exit /b 0
