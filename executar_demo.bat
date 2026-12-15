@echo off
cd /d "%~dp0"
python -m unittest discover -s tests -v || exit /b 1
python run_ticketing.py --scenario conflict --mode fifo || exit /b 1
python run_ticketing.py --scenario conflict --mode total || exit /b 1
python run_ticketing.py --scenario conflict --mode sequencer || exit /b 1
python run_ticketing.py --scenario workflow --mode sequencer || exit /b 1
python run_ticketing.py --scenario conflict --mode sequencer --peers 5 || exit /b 1
