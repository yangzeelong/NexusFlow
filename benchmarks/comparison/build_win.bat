@echo off
rem Builds the comparison programs with MSVC. Not part of the CMake build.
rem Keep .obj output next to the sources (this directory is gitignored for *.obj).
cd /d "%~dp0"
call "C:\Softwares\Microsoft Visual Studio\2022\Community\VC\Auxiliary\Build\vcvars64.bat" >nul
set SRC=%~dp0
set TF=C:\Code\3rdparty\taskflow
set TBB=C:\Code\3rdparty\oneapi-tbb-win\oneapi-tbb-2021.13.0
set CONTAINERS=%SRC%..\..\vendor\containers\include

cl /nologo /O2 /DNDEBUG /std:c++20 /EHsc /I "%TF%" /I "%TBB%\include" /I "%CONTAINERS%" "%SRC%tbb_graph.cpp" ^
   /Fe:"%SRC%cmp_tbb.exe" /link /LIBPATH:"%TBB%\lib\intel64\vc14" tbb12.lib || exit /b 1
cl /nologo /O2 /DNDEBUG /std:c++20 /EHsc /I "%TF%" /I "%CONTAINERS%" "%SRC%tf_pipeline.cpp" /Fe:"%SRC%cmp_tf.exe" || exit /b 1
cl /nologo /O2 /DNDEBUG /std:c++20 /EHsc /I "%TBB%\include" /I "%CONTAINERS%" "%SRC%tbb_pipeline.cpp" ^
   /Fe:"%SRC%cmp_tbbpipe.exe" /link /LIBPATH:"%TBB%\lib\intel64\vc14" tbb12.lib || exit /b 1
cl /nologo /O2 /DNDEBUG /std:c++20 /EHsc /I "%CONTAINERS%" "%SRC%raw_pipeline.cpp" /Fe:"%SRC%cmp_raw.exe" || exit /b 1
rem FastFlow and RaftLib are WSL2-only: FastFlow's MSVC shim lacks
rem pthread_cond_timedwait, and RaftLib master's typed class ports do not compile
rem with the GCC 9/11 toolchain either. See build_wsl.sh.
copy /y "%TBB%\redist\intel64\vc14\tbb12.dll" "%SRC%tbb12.dll" >nul
echo build-ok
