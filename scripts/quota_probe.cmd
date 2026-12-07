@echo off
REM Probe that reports whether the session token quota is usable again.
REM Override the check by setting FLOWFORGE_QUOTA_COMMAND to your own command.
REM Exit code 0 means "quota available, go ahead and continue".
if defined FLOWFORGE_QUOTA_COMMAND (
  %FLOWFORGE_QUOTA_COMMAND%
  exit /b %ERRORLEVEL%
)
echo [quota_probe] no FLOWFORGE_QUOTA_COMMAND configured, assuming the quota is available.
exit /b 0
