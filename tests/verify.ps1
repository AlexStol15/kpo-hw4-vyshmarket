param(
    [string]$BaseUrl = 'http://localhost:8080',
    [string]$RabbitUrl = 'http://localhost:15672'
)

$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.Net.Http
$http = [System.Net.Http.HttpClient]::new()
$http.Timeout = [TimeSpan]::FromSeconds(20)
$paymentsChanged = $false
$brokerStopped = $false

function Assert-Condition([bool]$Condition, [string]$Message) {
    if (-not $Condition) { throw $Message }
}

function Invoke-Compose([string[]]$Arguments) {
    & docker compose @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Docker Compose failed: $Arguments" }
}

function New-ApiRequest([string]$Method, [string]$Path, $Body = $null) {
    $request = [System.Net.Http.HttpRequestMessage]::new(
        [System.Net.Http.HttpMethod]::new($Method), $BaseUrl.TrimEnd('/') + $Path)
    if ($null -ne $Body) {
        $request.Content = [System.Net.Http.StringContent]::new(
            ($Body | ConvertTo-Json -Compress), [Text.Encoding]::UTF8, 'application/json')
    }
    return $request
}

function Invoke-Api([string]$Method, [string]$Path, $Body = $null, [int]$Expected = 200) {
    $request = New-ApiRequest $Method $Path $Body
    $response = $null
    try {
        $response = $http.SendAsync($request).GetAwaiter().GetResult()
        $text = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
        Assert-Condition ([int]$response.StatusCode -eq $Expected) "$Method $Path returned $([int]$response.StatusCode): $text"
        $result = $text | ConvertFrom-Json
        return $result
    }
    finally {
        $request.Dispose()
        if ($null -ne $response) { $response.Dispose() }
    }
}

function Wait-Ready {
    $probeId = [Guid]::NewGuid()
    $credentials = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes('market:market'))
    $headers = @{ Authorization = "Basic $credentials" }
    $deadline = [DateTime]::UtcNow.AddSeconds(90)
    $lastError = 'Readiness checks have not completed.'
    while ([DateTime]::UtcNow -lt $deadline) {
        try {
            $null = Invoke-Api GET '/health'
            $null = Invoke-Api GET "/orders?userId=$probeId"
            $null = Invoke-Api GET "/accounts/$probeId/balance" $null 404
            $broker = Invoke-RestMethod -Uri "$RabbitUrl/api/health/checks/ready-to-serve-clients" -Headers $headers -TimeoutSec 5 -DisableKeepAlive
            Assert-Condition ($broker.status -eq 'ok') 'RabbitMQ is not ready.'
            foreach ($queue in @('payment-requests', 'payment-results')) {
                $state = Invoke-RestMethod -Uri "$RabbitUrl/api/queues/%2F/$queue" -Headers $headers -TimeoutSec 5 -DisableKeepAlive
                Assert-Condition ($state.consumers -ge 1) "Consumers for $queue are not ready."
            }
            return
        }
        catch {
            $lastError = $_.Exception.Message
            Start-Sleep -Milliseconds 500
        }
    }
    throw "Services did not become ready within 90 seconds. Last error: $lastError"
}


function Wait-Order([string]$OrderId, [string]$UserId, [string]$Expected) {
    $deadline = [DateTime]::UtcNow.AddSeconds(90)
    while ([DateTime]::UtcNow -lt $deadline) {
        try {
            $order = Invoke-Api GET "/orders/$($OrderId)?userId=$UserId"
            if ($order.status -ne 'NEW') {
                Assert-Condition ($order.status -eq $Expected) "Order $OrderId became $($order.status), expected $Expected."
                return $order
            }
        }
        catch {
            if ($_.Exception.Message -like 'Order * became *') { throw }
        }
        Start-Sleep -Milliseconds 300
    }
    throw "Order $OrderId did not become $Expected."
}

function Get-PaymentEvent([string]$OrderId) {
    $query = "SELECT payload::text FROM outbox WHERE payload->>'orderId' = '$OrderId';"
    $text = & docker compose exec -T orders-db psql -U market -d orders -Atc $query
    if ($LASTEXITCODE -ne 0) { throw 'Could not read the Orders Outbox.' }
    return ($text -join [Environment]::NewLine) | ConvertFrom-Json
}

function Publish-Event([string]$Queue, $Event) {
    $credentials = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes('market:market'))
    $body = @{
        properties = @{ delivery_mode = 2 }
        routing_key = $Queue
        payload = ($Event | ConvertTo-Json -Compress)
        payload_encoding = 'string'
    } | ConvertTo-Json -Depth 5 -Compress
    $headers = @{ Authorization = "Basic $credentials" }
    $result = Invoke-RestMethod -Method Post -Uri "$RabbitUrl/api/exchanges/%2F/amq.default/publish" -Headers $headers -ContentType 'application/json' -Body $body -TimeoutSec 10 -DisableKeepAlive
    Assert-Condition ([bool]$result.routed) "RabbitMQ did not route the event to $Queue."
}


function Wait-QueueDrained([string]$Queue) {
    $credentials = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes('market:market'))
    $headers = @{ Authorization = "Basic $credentials" }
    Start-Sleep -Seconds 5
    $deadline = [DateTime]::UtcNow.AddSeconds(60)
    $emptyChecks = 0
    while ([DateTime]::UtcNow -lt $deadline) {
        $state = Invoke-RestMethod -Uri "$RabbitUrl/api/queues/%2F/$Queue" -Headers $headers -TimeoutSec 5 -DisableKeepAlive
        if (($state.messages_ready + $state.messages_unacknowledged) -eq 0) {
            $emptyChecks++
            if ($emptyChecks -ge 2) { return }
        }
        else { $emptyChecks = 0 }
        Start-Sleep -Seconds 1
    }
    throw "Queue $Queue did not drain."
}

Push-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
try {
    & docker info --format '{{.ServerVersion}}'
    if ($LASTEXITCODE -ne 0) { throw 'Docker must be running and accessible before this test.' }
    Wait-Ready
    $userId = [Guid]::NewGuid().ToString()
    $account = Invoke-Api POST '/accounts' @{ userId = $userId } 201
    Assert-Condition ($account.balance -eq 0) 'New account balance is not zero.'
    $null = Invoke-Api POST '/accounts' @{ userId = $userId } 409
    $null = Invoke-Api POST '/accounts/top-up' @{ userId = $userId; amount = 100 }
    $order = Invoke-Api POST '/orders' @{ userId = $userId; amount = 40; description = 'Successful payment' } 201
    Assert-Condition ($order.status -eq 'NEW') 'Order creation did not return NEW.'
    $null = Wait-Order $order.id $userId FINISHED
    $balance = Invoke-Api GET "/accounts/$userId/balance"
    Assert-Condition ($balance.balance -eq 60) 'Incorrect balance after payment.'
    $null = Invoke-Api GET "/orders/$($order.id)?userId=$([Guid]::NewGuid())" $null 404
    $listed = @(Invoke-Api GET "/orders?userId=$userId")
    Assert-Condition ($listed.Count -eq 1) 'User order list is incorrect.'
    Write-Output 'PASS account creation, top-up, asynchronous payment, ownership filtering, and order queries'

    $failed = Invoke-Api POST '/orders' @{ userId = $userId; amount = 100; description = 'Insufficient funds' } 201
    $null = Wait-Order $failed.id $userId CANCELLED
    $missingUser = [Guid]::NewGuid().ToString()
    $missing = Invoke-Api POST '/orders' @{ userId = $missingUser; amount = 10; description = 'Missing account' } 201
    $null = Wait-Order $missing.id $missingUser CANCELLED
    $null = Invoke-Api GET "/accounts/$missingUser/balance" $null 404
    $null = Invoke-Api POST '/accounts/top-up' @{ userId = $userId; amount = -1 } 400
    $null = Invoke-Api POST '/accounts/top-up' @{ userId = $userId; amount = 0.001 } 400
    $null = Invoke-Api POST '/orders' @{ userId = $userId; amount = 0; description = 'Invalid amount' } 400
    Write-Output 'PASS insufficient funds, nonexistent accounts, and invalid money amounts'

    $paymentsChanged = $true
    Invoke-Compose -Arguments @('up', '-d', '--no-deps', '--scale', 'payments=2', 'payments')
    $event = Get-PaymentEvent $order.id
    $originalEventId = $event.eventId
    for ($index = 0; $index -lt 12; $index++) { Publish-Event 'payment-requests' $event }
    for ($index = 0; $index -lt 12; $index++) {
        $event.eventId = [Guid]::NewGuid().ToString()
        Publish-Event 'payment-requests' $event
    }
    $failedEvent = Get-PaymentEvent $failed.id
    $null = Invoke-Api POST '/accounts/top-up' @{ userId = $userId; amount = 100 }
    $failedEvent.eventId = [Guid]::NewGuid().ToString()
    Publish-Event 'payment-requests' $failedEvent
    Wait-QueueDrained 'payment-requests'
    $balance = Invoke-Api GET "/accounts/$userId/balance"
    Assert-Condition ($balance.balance -eq 160) 'A duplicate successful or failed payment changed the balance.'
    $null = Wait-Order $failed.id $userId CANCELLED
    $paymentQuery = "SELECT count(*) FROM payments WHERE order_id = '$($order.id)';"
    $paymentCount = & docker compose exec -T payments-db psql -U market -d payments -Atc $paymentQuery
    if ($LASTEXITCODE -ne 0) { throw 'Could not inspect payment uniqueness.' }
    Assert-Condition ([int]($paymentCount -join '').Trim() -eq 1) 'More than one payment record exists for one order.'
    Publish-Event 'payment-results' @{
        eventId = [Guid]::NewGuid().ToString(); orderId = $order.id
        userId = $userId; success = $false; reason = 'Delayed conflicting result'
    }
    Wait-QueueDrained 'payment-results'
    $null = Wait-Order $order.id $userId FINISHED
    Write-Output 'PASS duplicate events, duplicate orders, failed-payment deduplication, and final-status protection with two Payments replicas'

    $concurrentUser = [Guid]::NewGuid().ToString()
    $null = Invoke-Api POST '/accounts' @{ userId = $concurrentUser } 201
    $null = Invoke-Api POST '/accounts/top-up' @{ userId = $concurrentUser; amount = 1000 }
    $pending = @()
    for ($index = 0; $index -lt 12; $index++) {
        $depositRequest = New-ApiRequest POST '/accounts/top-up' @{ userId = $concurrentUser; amount = 3.10 }
        $pending += [pscustomobject]@{ Request = $depositRequest; Task = $http.SendAsync($depositRequest); Expected = 200 }
        $orderRequest = New-ApiRequest POST '/orders' @{ userId = $concurrentUser; amount = 7.25; description = "Concurrent order $index" }
        $pending += [pscustomobject]@{ Request = $orderRequest; Task = $http.SendAsync($orderRequest); Expected = 201 }
    }
    $concurrentOrders = @()
    foreach ($operation in $pending) {
        $response = $null
        try {
            $response = $operation.Task.GetAwaiter().GetResult()
            $text = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
            Assert-Condition ([int]$response.StatusCode -eq $operation.Expected) "Concurrent operation failed: $text"
            if ($operation.Expected -eq 201) { $concurrentOrders += $text | ConvertFrom-Json }
        }
        finally {
            $operation.Request.Dispose()
            if ($null -ne $response) { $response.Dispose() }
        }
    }
    foreach ($concurrentOrder in $concurrentOrders) { $null = Wait-Order $concurrentOrder.id $concurrentUser FINISHED }
    $balance = Invoke-Api GET "/accounts/$concurrentUser/balance"
    Assert-Condition ([decimal]$balance.balance -eq 950.20) 'Concurrent balance updates lost money or deducted twice.'
    Write-Output 'PASS 12 concurrent deposits and 12 asynchronous deductions; final balance is 950.20'


    $limitedUser = [Guid]::NewGuid().ToString()
    $null = Invoke-Api POST '/accounts' @{ userId = $limitedUser } 201
    $null = Invoke-Api POST '/accounts/top-up' @{ userId = $limitedUser; amount = 100 }
    $competing = @()
    for ($index = 0; $index -lt 12; $index++) {
        $request = New-ApiRequest POST '/orders' @{ userId = $limitedUser; amount = 20; description = "Competing payment $index" }
        $competing += [pscustomobject]@{ Request = $request; Task = $http.SendAsync($request) }
    }
    foreach ($operation in $competing) {
        $response = $null
        try {
            $response = $operation.Task.GetAwaiter().GetResult()
            $text = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
            Assert-Condition ([int]$response.StatusCode -eq 201) "Competing order creation failed: $text"
        }
        finally {
            $operation.Request.Dispose()
            if ($null -ne $response) { $response.Dispose() }
        }
    }
    $deadline = [DateTime]::UtcNow.AddSeconds(90)
    do {
        $settled = @(Invoke-Api GET "/orders?userId=$limitedUser")
        if ($settled.Count -eq 12 -and @($settled | Where-Object status -EQ 'NEW').Count -eq 0) { break }
        Start-Sleep -Milliseconds 300
    } while ([DateTime]::UtcNow -lt $deadline)
    Assert-Condition ($settled.Count -eq 12 -and @($settled | Where-Object status -EQ 'NEW').Count -eq 0) 'Competing orders did not all reach a final status.'
    Assert-Condition (@($settled | Where-Object status -EQ 'FINISHED').Count -eq 5) 'Exactly five competing payments should succeed.'
    Assert-Condition (@($settled | Where-Object status -EQ 'CANCELLED').Count -eq 7) 'Exactly seven competing payments should fail.'
    $balance = Invoke-Api GET "/accounts/$limitedUser/balance"
    Assert-Condition ($balance.balance -eq 0) 'Concurrent payments overcharged the account.'
    Write-Output 'PASS competing payments stop at a zero balance without overdrawing the account'

    $brokerStopped = $true
    Invoke-Compose -Arguments @('stop', 'rabbitmq')
    $queued = Invoke-Api POST '/orders' @{ userId = $userId; amount = 10; description = 'Outbox recovery' } 201
    $current = Invoke-Api GET "/orders/$($queued.id)?userId=$userId"
    Assert-Condition ($current.status -eq 'NEW') 'An order should wait while RabbitMQ is stopped.'
    Invoke-Compose -Arguments @('start', 'rabbitmq')
    $brokerStopped = $false
    $null = Wait-Order $queued.id $userId FINISHED
    Write-Output 'PASS order acceptance during a broker outage and automatic Outbox delivery after recovery'

    Invoke-Compose -Arguments @('up', '-d', '--no-deps', '--scale', 'payments=1', 'payments')
    $paymentsChanged = $false
    $beforeRestart = Invoke-Api GET "/accounts/$userId/balance"
    Invoke-Compose -Arguments @('restart')
    Wait-Ready
    $afterRestart = Invoke-Api GET "/accounts/$userId/balance"
    Assert-Condition ($afterRestart.balance -eq $beforeRestart.balance) 'Balance did not survive restart.'
    $null = Wait-Order $order.id $userId FINISHED
    $event.eventId = $originalEventId
    Publish-Event 'payment-requests' $event
    Wait-QueueDrained 'payment-requests'
    $afterDuplicate = Invoke-Api GET "/accounts/$userId/balance"
    Assert-Condition ($afterDuplicate.balance -eq $beforeRestart.balance) 'Redelivery after restart deducted money again.'
    Write-Output 'PASS persistent balances, orders, and payment deduplication after restarting all containers'
    Write-Output 'All reliability checks passed.'
}
finally {
    if ($brokerStopped) { & docker compose start rabbitmq }
    if ($paymentsChanged) { & docker compose up -d --no-deps --scale payments=1 payments }
    $http.Dispose()
    Pop-Location
}






