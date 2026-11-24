@echo off
rem Registers a Windows scheduled task that runs the pipeline every day at 07:15.
rem Run it once from the project folder:   scripts\schedule_windows.bat
rem Check it:   schtasks /Query /TN "DSC620 nutrition pipeline"
rem Remove it:  schtasks /Delete /TN "DSC620 nutrition pipeline" /F
schtasks /Create /SC DAILY /ST 07:15 /TN "DSC620 nutrition pipeline" /TR "\"%~dp0run_daily.bat\"" /F
