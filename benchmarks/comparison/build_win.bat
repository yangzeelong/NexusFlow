@echo off
rem Builds the comparison programs with MSVC. Not part of the CMake build.
rem Keep .obj output next to the sources (this directory is gitignored for *.obj).
rem Set VSDEVCMD (optional; auto-detected via vswhere), TASKFLOW_DIR and ONETBB_DIR.
cd /d "%~dp0"
if not defined VSDEVCMD (
  if exist "%ProgramFiles(x86)%\Microsoft Visual Studio\Installer\vswhere.exe" (
    for /f "usebackq delims=" %%i in (`"%ProgramFiles(x86)%\Microsoft Visual Studio\Installer\vswhere.exe" -latest -property installationPath`) do set "VSDEVCMD=%%i\VC\Auxiliary\Build\vcvars64.bat"
  )
)
if not defined VSDEVCMD (
  echo build_win.bat: set VSDEVCMD to your vcvars64.bat >&2
  exit /b 1
)
call "%VSDEVCMD%" >nul
if not defined TASKFLOW_DIR (
  echo build_win.bat: set TASKFLOW_DIR to the Taskflow include root >&2
  exit /b 1
)
if not defined ONETBB_DIR (
  echo build_win.bat: set ONETBB_DIR to the oneTBB install root >&2
  exit /b 1
)
set SRC=%~dp0
set "TF=%TASKFLOW_DIR%"
set "TBB=%ONETBB_DIR%"
set BB_CORE=%SRC%..\..\vendor\bb-core\include

cl /nologo /O2 /DNDEBUG /std:c++20 /EHsc /I "%TF%" /I "%TBB%\include" /I "%BB_CORE%" "%SRC%tbb_graph.cpp" ^
   /Fe:"%SRC%cmp_tbb.exe" /link /LIBPATH:"%TBB%\lib\intel64\vc14" tbb12.lib || exit /b 1
cl /nologo /O2 /DNDEBUG /std:c++20 /EHsc /I "%TF%" /I "%BB_CORE%" "%SRC%tf_pipeline.cpp" /Fe:"%SRC%cmp_tf.exe" || exit /b 1
cl /nologo /O2 /DNDEBUG /std:c++20 /EHsc /I "%TBB%\include" /I "%BB_CORE%" "%SRC%tbb_pipeline.cpp" ^
   /Fe:"%SRC%cmp_tbbpipe.exe" /link /LIBPATH:"%TBB%\lib\intel64\vc14" tbb12.lib || exit /b 1
cl /nologo /O2 /DNDEBUG /std:c++20 /EHsc /I "%BB_CORE%" "%SRC%raw_pipeline.cpp" /Fe:"%SRC%cmp_raw.exe" || exit /b 1
rem FastFlow and RaftLib are WSL2-only: FastFlow's MSVC shim lacks
rem pthread_cond_timedwait, and RaftLib master's typed class ports do not compile
rem with the GCC 9/11 toolchain either. See build_wsl.sh.
copy /y "%TBB%\redist\intel64\vc14\tbb12.dll" "%SRC%tbb12.dll" >nul
echo build-ok
