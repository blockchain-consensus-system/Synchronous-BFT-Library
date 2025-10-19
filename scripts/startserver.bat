@echo off
rd /s/q var\log
start server.exe 0
start server.exe 1
start server.exe 2