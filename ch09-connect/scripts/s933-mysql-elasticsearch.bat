@echo off
setlocal
REM 책 9.3.3 MySQL -^> Kafka -^> Elasticsearch.
REM Connect 는 kdg 스택이다. MySQL/Elasticsearch 는 별도 Compose 로 이 스크립트가 올린다.
REM 책의 type.name=mysql-data 는 커넥터 11 부터 제거되어 payload 에 없다.

set "ROOT=%~dp0..\.."
set "PAYLOAD=%~dp0payload"
set "CONNECT=http://localhost:8083"

curl.exe -fsS "%CONNECT%/" >nul
if errorlevel 1 (
    echo Connect REST가 응답하지 않습니다. gradlew.bat composeUp 으로 kdg 스택을 올리세요.
    exit /b 1
)
docker network inspect kdg_default >nul 2>&1
if errorlevel 1 (
    echo kdg_default 네트워크가 없습니다. gradlew.bat composeUp 을 먼저 실행하세요.
    exit /b 1
)

echo == external compose up ^(mysql, elasticsearch^) ==
docker compose -p kdg-ch09-external -f "%ROOT%\docker\ch09\compose-ch09-mysql-elasticsearch.yml" up -d --wait
if errorlevel 1 exit /b 1

echo == mysql login rows ==
docker exec kdg-ch09-mysql mysql -uroot test -e "INSERT INTO login (username, login_time) SELECT 'gwenshap', NOW() WHERE NOT EXISTS (SELECT 1 FROM login WHERE username = 'gwenshap'); INSERT INTO login (username, login_time) SELECT 'tpalino', NOW() WHERE NOT EXISTS (SELECT 1 FROM login WHERE username = 'tpalino'); SELECT username, login_time FROM login;"
if errorlevel 1 exit /b 1

echo == curl PUT connector-plugins/JdbcSourceConnector/config/validate ==
curl.exe -fsS -X PUT -H "Content-Type: application/json" --data "@%PAYLOAD%\jdbc-source-validate.json" "%CONNECT%/connector-plugins/JdbcSourceConnector/config/validate" -o "%TEMP%\kdg-jdbc-validate.json"
if errorlevel 1 exit /b 1
powershell -NoProfile -Command "$d = Get-Content -Raw $env:TEMP\kdg-jdbc-validate.json | ConvertFrom-Json; Write-Output ('validate configs ' + @($d.configs).Count)"
if errorlevel 1 exit /b 1

call :delete mysql-login-connector
call :post "%PAYLOAD%\mysql-login-connector.json"
if errorlevel 1 exit /b 1
call :wait mysql-login-connector
if errorlevel 1 exit /b 1

echo == kafka-console-consumer mysql.login ==
docker exec kdg-single-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic mysql.login --from-beginning --max-messages 1 --timeout-ms 30000
if errorlevel 1 exit /b 1

echo == curl http://localhost:9200/ ==
curl.exe -fsS http://localhost:9200/
echo.

call :delete elastic-login-connector
call :post "%PAYLOAD%\elastic-login-connector.json"
if errorlevel 1 exit /b 1
call :wait elastic-login-connector
if errorlevel 1 exit /b 1

echo == curl localhost:9200/_cat/indices?v ==
curl.exe -fsS "http://localhost:9200/_cat/indices?v"
echo.

docker exec kdg-ch09-mysql mysql -uroot test -e "INSERT INTO login (username, login_time) SELECT 'nnarkede', NOW() WHERE NOT EXISTS (SELECT 1 FROM login WHERE username = 'nnarkede');"
if errorlevel 1 exit /b 1

echo == curl mysql.login/_search ==
set FOUND=0
for /L %%I in (1,1,30) do (
    curl.exe -fsS "http://localhost:9200/mysql.login/_search?q=username:nnarkede" | findstr /C:"nnarkede" >nul
    if not errorlevel 1 (
        set FOUND=1
        goto :searched
    )
    ping -n 3 127.0.0.1 >nul
)
:searched
if not "%FOUND%"=="1" (
    echo Elasticsearch 에서 nnarkede 를 찾지 못했습니다.
    exit /b 1
)

echo == curl mysql.login/_search?pretty=true ==
curl.exe -fsS "http://localhost:9200/mysql.login/_search?pretty=true"
echo.
echo s933-mysql-elasticsearch ok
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
