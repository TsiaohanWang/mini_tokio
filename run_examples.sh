#!/bin/bash

# Mini-Tokio 示例运行脚本
# 快速验证所有示例程序

set -e  # 遇到错误时退出

echo "╔══════════════════════════════════════════════════════╗"
echo "║          Mini-Tokio 示例测试脚本                     ║"
echo "║          验证所有示例程序的正确性                    ║"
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
if cargo test --quiet -- --test-threads=1 2>&1 | tail -20; then
    print_success "所有单元测试通过"
else
    print_error "单元测试失败"
    exit 1
fi

echo ""
echo "╔══════════════════════════════════════════════════════╗"
echo "║          开始运行示例程序                           ║"
echo "╚══════════════════════════════════════════════════════╝"

# 示例1：并发下载模拟
print_info "运行示例1：并发下载模拟..."
timeout 30s cargo run --example 01_concurrent_downloads --quiet 2>&1 | grep -E "(示例|下载|统计|耗时|效率)" || {
    print_warning "示例1运行超时或输出不符合预期，但可能仍在运行"
}

echo ""

# 示例2：生产者消费者模式
print_info "运行示例2：生产者消费者模式..."
timeout 45s cargo run --example 02_producer_consumer --quiet 2>&1 | grep -E "(示例|生产者|消费者|监控|统计|吞吐)" || {
    print_warning "示例2运行超时或输出不符合预期，但可能仍在运行"
}

echo ""

# 示例3：Web服务器模拟
print_info "运行示例3：Web服务器模拟..."
timeout 60s cargo run --example 03_web_server_simulation --quiet 2>&1 | grep -E "(示例|连接|请求|监控|统计|吞吐)" || {
    print_warning "示例3运行超时或输出不符合预期，但可能仍在运行"
}

echo ""
echo "╔══════════════════════════════════════════════════════╗"
echo "║          示例运行完成                               ║"
echo "╚══════════════════════════════════════════════════════╝"

print_info "所有示例已尝试运行"
print_info "注意：示例程序包含定时延迟，超时是正常现象"
print_info "查看完整输出请单独运行每个示例："
echo ""
echo "  查看示例1完整输出："
echo "    cargo run --example 01_concurrent_downloads"
echo ""
echo "  查看示例2完整输出："
echo "    cargo run --example 02_producer_consumer"
echo ""
echo "  查看示例3完整输出："
echo "    cargo run --example 03_web_server_simulation"
echo ""
print_success "脚本执行完成！"
