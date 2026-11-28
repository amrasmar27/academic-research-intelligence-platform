# Environment check for Windows: Java and Docker only. Run in PowerShell.
Write-Host "== Java (expected: 21) =="
java -version

Write-Host ""
Write-Host "== Docker =="
docker --version
docker ps
