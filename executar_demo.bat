@echo off
cd /d "%~dp0"
python -m unittest discover -s tests -v || exit /b 1
python run_ticketing.py --scenario conflict --mode fifo || exit /b 1
python run_ticketing.py --scenario conflict --mode total || exit /b 1
python run_ticketing.py --scenario workflow --mode total || exit /b 1
python run_ticketing.py --scenario fifo --mode total || exit /b 1
