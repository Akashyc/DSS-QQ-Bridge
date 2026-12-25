@echo off
chcp 65001 >nul
cd /d "%~dp0"
if not exist "node_modules" (
  echo [DSS-QQ-Bridge-Demo] 正在安装依赖...
  call pnpm install
)
echo [DSS-QQ-Bridge-Demo] 正在构建并启动服务...
call pnpm run dev
pause
