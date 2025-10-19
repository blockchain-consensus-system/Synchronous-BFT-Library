@echo off
rd /s/q var\log
start server.exe 0
start server.exe 1
start server.exe 2
rem start client.exe 100 0 10 hi
start client.exe 100 1 800000 hi
rem start client.exe 100 1 800000 hi 100