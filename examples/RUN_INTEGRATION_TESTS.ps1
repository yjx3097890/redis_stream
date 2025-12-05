# PowerShell script to run all integration tests
# Usage: .\examples\RUN_INTEGRATION_TESTS.ps1

Write-Host "=== Redis Stream 集成测试套件 ===" -ForegroundColor Cyan
Write-Host ""

# Check if Redis is running
Write-Host "检查 Redis 连接..." -ForegroundColor Yellow
try {
    $redisCheck = redis-cli ping 2>&1
    if ($redisCheck -match "PONG") {
        Write-Host "✅ Redis 连接正常" -ForegroundColor Green
    } else {
        Write-Host "❌ Redis 未响应，请启动 Redis 服务器" -ForegroundColor Red
        Write-Host "   运行: redis-server" -ForegroundColor Yellow
        exit 1
    }
} catch {
    Write-Host "❌ 无法连接到 Redis，请确保 Redis 已安装并运行" -ForegroundColor Red
    exit 1
}

Write-Host ""

# List of integration tests
$tests = @(
    @{
        Name = "integration_retry_flow"
        Description = "端到端重试流程测试"
    },
    @{
        Name = "integration_delayed_execution"
        Description = "延迟执行测试"
    },
    @{
        Name = "integration_timeout_handling"
        Description = "超时处理测试"
    },
    @{
        Name = "integration_dead_letter_queue"
        Description = "死信队列测试"
    },
    @{
        Name = "integration_delay_retry_combined"
        Description = "延迟+重试组合测试"
    }
)

$passed = 0
$failed = 0
$failedTests = @()

foreach ($test in $tests) {
    Write-Host "========================================" -ForegroundColor Cyan
    Write-Host "运行测试: $($test.Description)" -ForegroundColor Cyan
    Write-Host "文件: $($test.Name).rs" -ForegroundColor Cyan
    Write-Host "========================================" -ForegroundColor Cyan
    Write-Host ""
    
    # Run the test
    cargo run --example $test.Name 2>&1 | Out-Host
    
    if ($LASTEXITCODE -eq 0) {
        Write-Host ""
        Write-Host "✅ 测试通过: $($test.Description)" -ForegroundColor Green
        $passed++
    } else {
        Write-Host ""
        Write-Host "❌ 测试失败: $($test.Description)" -ForegroundColor Red
        $failed++
        $failedTests += $test.Description
    }
    
    Write-Host ""
    Write-Host "等待 2 秒后继续..." -ForegroundColor Yellow
    Start-Sleep -Seconds 2
    Write-Host ""
}

# Summary
Write-Host "========================================" -ForegroundColor Cyan
Write-Host "测试总结" -ForegroundColor Cyan
Write-Host "========================================" -ForegroundColor Cyan
Write-Host "总测试数: $($tests.Count)" -ForegroundColor White
Write-Host "通过: $passed" -ForegroundColor Green
Write-Host "失败: $failed" -ForegroundColor $(if ($failed -eq 0) { "Green" } else { "Red" })

if ($failed -gt 0) {
    Write-Host ""
    Write-Host "失败的测试:" -ForegroundColor Red
    foreach ($failedTest in $failedTests) {
        Write-Host "  - $failedTest" -ForegroundColor Red
    }
    exit 1
} else {
    Write-Host ""
    Write-Host "🎉 所有集成测试通过！" -ForegroundColor Green
    exit 0
}
