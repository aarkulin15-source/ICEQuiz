@echo off
title ICEQuiz
cd /d "%~dp0"
echo.
echo  Starting ICEQuiz...
echo.
start "" http://localhost:8080
"C:\Users\aarku\anaconda3\python.exe" app.py
pause
