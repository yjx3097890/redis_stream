#!/bin/bash
# Bash script to run all integration tests
# Usage: ./examples/run_integration_tests.sh

set -e

echo "=== Redis Stream 集成测试套件 ==="
echo ""

# Check if Redis is running
echo "检查 Redis 连接..."
if redis-cli ping > /dev/null 2>&1; then
    echo "✅ Redis 连接正常"
else
    echo "❌ Redis 未响应，请启动 Redis 服务器"
    echo "   运行: redis-server"
    exit 1
fi

echo ""

# List of integration tests
declare -a tests=(
    "integration_retry_flow:端到端重试流程测试"
    "integration_delayed_execution:延迟执行测试"
    "integration_timeout_handling:超时处理测试"
    "integration_dead_letter_queue:死信队列测试"
    "integration_delay_retry_combined:延迟+重试组合测试"
)

passed=0
failed=0
failed_tests=()

for test_info in "${tests[@]}"; do
    IFS=':' read -r test_name test_desc <<< "$test_info"
    
    echo "========================================"
    echo "运行测试: $test_desc"
    echo "文件: ${test_name}.rs"
    echo "========================================"
    echo ""
    
    # Run the test
    if cargo run --example "$test_name"; then
        echo ""
        echo "✅ 测试通过: $test_desc"
        ((passed++))
    else
        echo ""
        echo "❌ 测试失败: $test_desc"
        ((failed++))
        failed_tests+=("$test_desc")
    fi
    
    echo ""
    echo "等待 2 秒后继续..."
    sleep 2
    echo ""
done

# Summary
echo "========================================"
echo "测试总结"
echo "========================================"
echo "总测试数: ${#tests[@]}"
echo "通过: $passed"
echo "失败: $failed"

if [ $failed -gt 0 ]; then
    echo ""
    echo "失败的测试:"
    for failed_test in "${failed_tests[@]}"; do
        echo "  - $failed_test"
    done
    exit 1
else
    echo ""
    echo "🎉 所有集成测试通过！"
    exit 0
fi
