# psql without installing PostgreSQL on the host: runs psql inside the kepware-postgres container.
# Accepts normal psql arguments; -h/-p are dropped (the container's own server is used).
# Examples:
#   .\infra\local-docker\psql.ps1 -U postgres -d kepware_alerts -c "SELECT count(*) FROM telemetry_landing;"
#   .\infra\demo\demo-watch.ps1 -Psql .\infra\local-docker\psql.ps1 -StoreForwardDir "<folder>" -Assets DEMO01,DEMO02,DEMO03,DEMO04
$forward = @()
for ($i = 0; $i -lt $args.Count; $i++) {
    if ($args[$i] -eq '-h' -or $args[$i] -eq '-p') {
        $i++
        continue
    }
    $forward += $args[$i]
}
docker exec -i kepware-postgres psql @forward
exit $LASTEXITCODE
