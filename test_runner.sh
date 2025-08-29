#!/bin/bash

# Individual Test Runner for Kafka Python Application
# Script untuk menjalankan test individual dengan logging detail

set -e

PROJECT_DIR="/Users/dwickyferiansyahputra/Public/portofolio/mastering-kafka-python"
LOG_DIR="$PROJECT_DIR/test_logs"
TIMESTAMP=$(date +"%Y%m%d_%H%M%S")

# Buat direktori log jika belum ada
mkdir -p "$LOG_DIR"

# Fungsi untuk logging
log_test() {
    local test_name="$1"
    local status="$2"
    local message="$3"
    local log_file="$LOG_DIR/test_${test_name}_${TIMESTAMP}.log"
    
    echo "[$TIMESTAMP] [$status] $test_name: $message" | tee -a "$log_file"
}

# Fungsi untuk menjalankan test individual
run_individual_test() {
    local test_name="$1"
    local test_script="$2"
    local log_file="$LOG_DIR/test_${test_name}_${TIMESTAMP}.log"
    
    echo "===========================================" | tee -a "$log_file"
    echo "🧪 Running Test: $test_name" | tee -a "$log_file"
    echo "Time: $(date)" | tee -a "$log_file"
    echo "===========================================" | tee -a "$log_file"
    
    # Aktifkan virtual environment
    if [ -d "kafka-env" ]; then
        source kafka-env/bin/activate
        echo "✅ Virtual environment activated" | tee -a "$log_file"
    fi
    
    # Jalankan test
    echo "🚀 Executing: python3 $test_script" | tee -a "$log_file"


    if timeout 60 python3 "$test_script" 2>&1 | tee -a "$log_file"; then
        log_test "$test_name" "SUCCESS" "Test completed successfully"
        echo "✅ $test_name: PASSED" | tee -a "$log_file"
        return 0
    else
        log_test "$test_name" "FAILED" "Test failed or timed out"
        echo "❌ $test_name: FAILED" | tee -a "$log_file"
        return 1
    fi
}

# Menu untuk memilih test
show_menu() {
        echo "🧪 Kafka Python Test Suite - Individual Test Runner"
        echo "=================================================="
    echo "1. Test Connection Only"
    echo "2. Test Topic Management"
    echo "3. Test Producer Only"
    echo "4. Test Consumer Only"
    echo "5. Test Offset Management"
    echo "6. Test Complete Integration"
    echo "7. Run All Tests Sequentially"
    echo "8. View Test Logs"
    echo "9. Clean Test Logs"
    echo "0. Exit"
    echo "=================================================="
}

# Fungsi untuk melihat logs
view_logs() {
    echo "📋 Available Test Logs:"
    ls -la "$LOG_DIR"/*.log 2>/dev/null || echo "No logs found"
    
    echo ""
    echo "Enter log filename to view (or press Enter to skip):"
    read -r log_file
    
    if [ -n "$log_file" ] && [ -f "$LOG_DIR/$log_file" ]; then
        echo "📄 Contents of $log_file:"
        echo "=========================="
        cat "$LOG_DIR/$log_file"
    fi
}

# Fungsi untuk membersihkan logs
clean_logs() {
    echo "🧹 Cleaning test logs..."
    rm -f "$LOG_DIR"/*.log
    echo "✅ Test logs cleaned"
}

# Main script
main() {
    cd "$PROJECT_DIR"
    
    while true; do
        show_menu
        echo "Choose test to run:"
        read -r choice
        
        case $choice in
            1)
                run_individual_test "connection" "tests/individual/test_connection_only.py"
                ;;
            2)
                run_individual_test "topic_management" "tests/individual/test_topic_management.py"
                ;;
            3)
                run_individual_test "producer" "tests/individual/test_producer_only.py"
                ;;
            4)
                run_individual_test "consumer" "tests/individual/test_consumer_only.py"
                ;;
            5)
                run_individual_test "offset_management" "tests/individual/test_offset_management.py"
                ;;
            6)
                run_individual_test "integration" "tests/individual/test_integration.py"
                ;;
            7)
                echo "🚀 Running all tests sequentially..."
                run_individual_test "connection" "tests/individual/test_connection_only.py"
                run_individual_test "topic_management" "tests/individual/test_topic_management.py"
                run_individual_test "producer" "tests/individual/test_producer_only.py"
                run_individual_test "consumer" "tests/individual/test_consumer_only.py"
                run_individual_test "offset_management" "tests/individual/test_offset_management.py"
                run_individual_test "integration" "tests/individual/test_integration.py"
                echo "🎉 All tests completed!"
                ;;
            8)
                view_logs
                ;;
            9)
                clean_logs
                ;;
            0)
                echo "👋 Goodbye!"
                exit 0
                ;;
            *)
                echo "❌ Invalid choice. Please try again."
                ;;
        esac
        
        echo ""
        echo "Press Enter to continue..."
        read -r
    done
}

main "$@"
