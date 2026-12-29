@echo off
:: Nightly run: collect everything, then hibernate the PC. A run that starts
:: after 6 in the morning (a missed night being made up for) does not hibernate.
:: scripts\install_task.ps1 schedules it. Log: logs\runner.log

:: The folder of this file, so the checkout can live anywhere.
cd /d "%~dp0"
set START_HOUR=%time:~0,2%
if not exist logs mkdir logs
call .venv\Scripts\activate.bat

echo ======== Started: %date% %time% ======== >> logs\runner.log

:: --options covers 50 tickers a night, --backfill 50 former index members,
:: --fundamentals skips itself unless the last snapshot is a week old.
market-data-run --indices --macro --fundamentals --analyst-estimates --options --backfill --merge >> logs\runner.log 2>&1

echo ======== Finished: %date% %time%  (exit code %errorlevel%) ======== >> logs\runner.log

:: Hibernate. To sleep instead: rundll32.exe powrprof.dll,SetSuspendState 0,1,0
if %START_HOUR% LSS 6 shutdown /h
