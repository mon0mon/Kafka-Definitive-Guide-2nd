@echo off
setlocal
REM 책 9.3.1 카프카 커넥트 실행하기의 REST 확인과 9.3.2 파일 소스/파일 싱크.
REM 사전: gradlew.bat composeUp

set "ROOT=%~dp0..\.."
set "PAYLOAD=%~dp0payload"
set "CONNECT=http://localhost:8083"

curl.exe -fsS "%CONNECT%/" >nul
if errorlevel 1 (
    echo Connect REST가 응답하지 않습니다. gradlew.bat composeUp 으로 kdg 스택을 올리세요.
    exit /b 1
)

echo == curl %CONNECT%/ ==
curl.exe -fsS "%CONNECT%/"
echo.
echo == curl %CONNECT%/connector-plugins ==
curl.exe -fsS "%CONNECT%/connector-plugins"
echo.

call :delete load-kafka-config
call :delete dump-kafka-config

call :post "%PAYLOAD%\load-kafka-config.json"
if errorlevel 1 exit /b 1
call :wait load-kafka-config
if errorlevel 1 exit /b 1

call :post "%PAYLOAD%\dump-kafka-config.json"
if errorlevel 1 exit /b 1
call :wait dump-kafka-config
if errorlevel 1 exit /b 1

echo == sink file copy-of-server-properties ==
set OK=0
for /L %%I in (1,1,20) do (
    docker exec kdg-single-connect test -s /tmp/connect-work/copy-of-server-properties >nul 2>&1
    if not errorlevel 1 (
        set OK=1
        goto :fileok
    )
    ping -n 3 127.0.0.1 >nul
)
:fileok
if not "%OK%"=="1" (
    echo 싱크 파일이 만들어지지 않았습니다.
    exit /b 1
)
docker exec kdg-single-connect wc -l /tmp/connect-work/copy-of-server-properties

echo == curl -X DELETE dump-kafka-config ==
call :delete dump-kafka-config
echo s93-connect ok
exit /b 0

:delete
curl.exe -sS -o nul -w "DELETE %~1 -> HTTP %%{http_code}\n" -X DELETE "%CONNECT%/connectors/%~1"
exit /b 0

:post
set "BODY=%TEMP%\kdg-connect-body.txt"
curl.exe -sS -o "%BODY%" -w "%%{http_code}" -X POST -H "Content-Type: application/json" --data "@%~1" "%CONNECT%/connectors" > "%TEMP%\kdg-connect-code.txt"
set /p CODE=<"%TEMP%\kdg-connect-code.txt"
echo == POST %~nx1 HTTP %CODE% ==
type "%BODY%"
echo.
if %CODE% LSS 200 exit /b 1
if %CODE% GEQ 300 exit /b 1
exit /b 0

:wait
powershell -NoProfile -File "%~dp0wait-connector.ps1" -Name "%~1"
exit /b %ERRORLEVEL%
