' Hidden launcher for the active MASQUE fleet parser (wrouter hot-reloads the
' candidates file; no console window is created).
Set sh = CreateObject("WScript.Shell")
sh.Run """C:\Users\jotaro\AppData\Local\Programs\Python\Python312\pythonw.exe"" ""D:\С_PROJECTS\rust-router\scripts\masque_fleet_refresh.py""", 0, False
