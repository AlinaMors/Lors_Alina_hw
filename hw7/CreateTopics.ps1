$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    & docker compose up -d --wait --wait-timeout 180 kafka
    if ($LASTEXITCODE -ne 0) { throw 'Kafka container did not start.' }

    $ready = $false
    for ($attempt = 0; $attempt -lt 60; $attempt++) {
        & docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list *> $null
        if ($LASTEXITCODE -eq 0) { $ready = $true; break }
        Start-Sleep -Seconds 2
    }
    if (-not $ready) { throw 'Kafka did not become ready in 120 seconds.' }

    foreach ($topic in @('vacancies', 'answers')) {
        & docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic $topic --bootstrap-server kafka:29092 --partitions 1 --replication-factor 1
        if ($LASTEXITCODE -ne 0) { throw "Could not create topic $topic." }
    }
    Write-Host 'Topics vacancies and answers are ready.'
} finally {
    Pop-Location
}

