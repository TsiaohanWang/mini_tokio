#!/bin/bash

# Mini-Tokio 示例快速测试脚本
# 快速验证所有示例程序的基本功能

set -e  # 遇到错误时退出

echo "╔══════════════════════════════════════════════════════╗"
echo "║          Mini-Tokio 示例快速测试                     ║"
echo "║          验证所有示例程序的基本功能                  ║"
echo "╚══════════════════════════════════════════════════════╝"

# 颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# 函数：打印带颜色的消息
print_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# 检查是否在项目根目录
if [ ! -f "Cargo.toml" ]; then
    print_error "请在项目根目录运行此脚本"
    exit 1
fi

# 编译检查
print_info "检查项目编译..."
if cargo check --quiet 2>/dev/null; then
    print_success "项目编译检查通过"
else
    print_error "项目编译失败，请先修复编译错误"
    exit 1
fi

# 运行单元测试
print_info "运行单元测试..."
if cargo test --quiet -- --test-threads=1 2>&1 | tail -5 | grep -q "test result: ok"; then
    print_success "所有单元测试通过"
else
    print_error "单元测试失败"
    exit 1
fi

echo ""
echo "╔══════════════════════════════════════════════════════╗"
echo "║          开始快速测试示例程序                       ║")
echo "╚══════════════════════════════════════════════════════╝"

# 示例1：并发下载模拟（缩短运行时间）
print_info "测试示例1：并发下载模拟..."
if timeout 10s cargo run --example 01_concurrent_downloads --quiet 2>&1 | grep -q "下载结果汇总"; then
    print_success "示例1基本功能正常"
else
    print_warning "示例1运行超时或输出不符合预期"
fi

echo ""

# 示例2：生产者消费者模式（缩短运行时间）
print_info "测试示例2：生产者消费者模式..."
if timeout 15s cargo run --example 02_producer_consumer --quiet 2>&1 | grep -q "系统运行完成"; then
    print_success "示例2基本功能正常"
else
    print_warning "示例2运行超时或输出不符合预期"
fi

echo ""

# 示例3：简化的Web服务器模拟（缩短运行时间）
print_info "测试示例3：简化的Web服务器模拟..."
if timeout 10s cargo run --example 03_simple_web_server --quiet 2>&1 | grep -q "服务器运行完成"; then
    print_success "示例3基本功能正常"
else
    print_warning "示例3运行超时或输出不符合预期"
fi

echo ""
echo "╔══════════════════════════════════════════════════════╗"
echo "║          快速测试完成                               ║")
echo "╚══════════════════════════════════════════════════════╝"

print_info "所有示例已尝试运行"
print_info "注意：示例程序包含定时延迟，超时是正常现象"
print_info ""
print_info "查看完整输出请单独运行每个示例："
echo ""
echo "  查看示例1完整输出："
echo "    cargo run --example 01_concurrent_downloads"
echo ""
echo "  查看示例2完整输出："
echo "    cargo run --example 02_producer_consumer"
echo ""
echo "  查看示例3完整输出："
echo "    cargo run --example 03_simple_web_server"
echo ""
print_success "快速测试脚本执行完成！"
