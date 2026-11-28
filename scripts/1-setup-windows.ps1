# Run in PowerShell AS ADMINISTRATOR. Restart the PC if WSL asks for it.
winget install -e --id Docker.DockerDesktop
wsl --install -d Ubuntu
Write-Host "Restart if asked, open Ubuntu once to create a user, then run scripts/2-setup-wsl.sh inside Ubuntu."
