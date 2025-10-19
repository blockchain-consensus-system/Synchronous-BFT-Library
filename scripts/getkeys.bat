@echo off
rd /s/q var\log
rd /s/q etc\key
rd /s/q etc\thresprf_key

rem f=1
start keygen.exe 3 2
start ecdsagen.exe 0 2

rem f=10
rem start keygen.exe 21 11
rem start ecdsagen.exe 0 20

rem f=20
rem start keygen.exe 41 21
rem start ecdsagen.exe 0 40

rem f=30
rem start keygen.exe 61 31
rem start ecdsagen.exe 0 60

rem f=45
rem start keygen.exe 91 46
rem start ecdsagen.exe 0 90

rem f=60
rem start keygen.exe 121 61
rem start ecdsagen.exe 0 120