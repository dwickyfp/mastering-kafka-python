#!/usr/bin/env python3
"""
Test Producer Only - Individual Test

Test ini menguji producer Kafka secara terpisah.
"""

import sys
import os
import time
import json

# Add src to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

from src.config import get_kafka_config
from src.services import KafkaConnectionService, TopicManagementService, KafkaProducerService
from src.utils import get_logger


def test_producer_only():
    """Test producer Kafka secara individual."""
    print("📤 Testing Kafka Producer...")
    print("=" * 50)
    
    logger = get_logger()
    connection_service = None
    producer_service = None
    topic_service = None
    
    try:
        # 1. Setup services
        print("🔗 Setting up Kafka services...")
        config = get_kafka_config()
        
        # Connection
        connection_service = KafkaConnectionService(config)
        if not connection_service.connect():
            print("❌ Failed to connect to Kafka")
            return False
        
        # Topic management (for test topic creation)
        admin_client = connection_service.get_admin_client()
        topic_service = TopicManagementService(admin_client, config)
        
        # Producer
        producer_service = KafkaProducerService(config)
        if not producer_service.initialize():
            print("❌ Failed to initialize producer")
            return False
        
        print("✅ All services initialized")
        
        # 2. Create test topic
        test_topic = f"producer-test-{int(time.time())}"
        print(f"📂 Creating test topic: {test_topic}")
        
        if not topic_service.create_topic(test_topic, num_partitions=3):
            print(f"❌ Failed to create test topic")
            return False
        
        print(f"✅ Test topic '{test_topic}' created")
        
        # 3. Test basic message sending
        print("📤 Testing basic message sending...")
        
        test_messages = [
            "Simple string message",
            {"type": "json", "data": "test", "timestamp": time.time()},
            {"user_id": 123, "action": "login", "ip": "192.168.1.1"},
            123456,  # Number
            {"complex": {"nested": {"data": [1, 2, 3]}}},
        ]
        
        sent_count = 0
        for i, message in enumerate(test_messages):
            print(f"   📨 Sending message {i+1}: {type(message).__name__}")
            print(f"   📝 Message content: {json.dumps(message, default=str, indent=2) if not isinstance(message, (int, float)) else message}")
            
            success = producer_service.send_message(
                topic=test_topic,
                message=message,
                key=f"test-key-{i}",
                headers={"test_id": str(i), "message_type": "test"}
            )
            
            if success:
                sent_count += 1
                print(f"   ✅ Message {i+1} sent successfully")
                print(f"   📤 Sent to topic: {test_topic}, key: test-key-{i}")
                print(f"   📋 Headers: {{'test_id': '{i}', 'message_type': 'test'}}")
            else:
                print(f"   ❌ Message {i+1} failed to send")
                print(f"   📝 Failed content: {json.dumps(message, default=str) if not isinstance(message, (int, float)) else message}")
            
            print("   " + "-" * 40)
            time.sleep(0.1)  # Small delay
        
        print(f"✅ Basic sending complete: {sent_count}/{len(test_messages)} messages sent")
        
        # 4. Test message sending with different partitions
        print("🔀 Testing partition-specific sending...")
        
        for partition in range(3):  # We created 3 partitions
            message = {
                "partition_test": True,
                "target_partition": partition,
                "timestamp": time.time()
            }
            
            print(f"   📨 Sending to partition {partition}:")
            print(f"   📝 Content: {json.dumps(message, indent=2)}")
            
            success = producer_service.send_message(
                topic=test_topic,
                message=message,
                key=f"partition-{partition}",
                partition=partition
            )
            
            if success:
                print(f"   ✅ Message sent to partition {partition}")
                print(f"   📤 Topic: {test_topic}, Key: partition-{partition}, Partition: {partition}")
            else:
                print(f"   ❌ Failed to send to partition {partition}")
            
            print("   " + "-" * 30)
        
        # 5. Test bulk message sending
        print("📦 Testing bulk message sending...")
        bulk_start = time.time()
        bulk_count = 10
        bulk_success = 0
        
        for i in range(bulk_count):
            message = {
                "bulk_test": True,
                "message_id": i,
                "data": f"Bulk message #{i}",
                "timestamp": time.time()
            }
            
            if i < 3 or i >= bulk_count - 2:  # Show first 3 and last 2 messages
                print(f"   📨 Bulk message {i+1}:")
                print(f"   📝 Content: {json.dumps(message, indent=2)}")
            elif i == 3:
                print(f"   📦 ... sending bulk messages {i+1} to {bulk_count-2} ...")
            
            if producer_service.send_message(
                topic=test_topic,
                message=message,
                key=f"bulk-{i}"
            ):
                bulk_success += 1
                if i < 3 or i >= bulk_count - 2:
                    print(f"   ✅ Bulk message {i+1} sent successfully")
                    print(f"   📤 Topic: {test_topic}, Key: bulk-{i}")
                    print("   " + "-" * 25)
        
        bulk_time = time.time() - bulk_start
        print(f"✅ Bulk sending complete: {bulk_success}/{bulk_count} in {bulk_time:.2f}s")
        
        # 6. Test producer queue management
        print("🔄 Testing producer queue management...")
        
        queue_size_before = producer_service.get_queue_size()
        print(f"   Queue size before flush: {queue_size_before}")
        
        # Flush producer
        flush_start = time.time()
        remaining = producer_service.flush(timeout=10.0)
        flush_time = time.time() - flush_start
        
        print(f"   ✅ Producer flushed in {flush_time:.2f}s, {remaining} messages remaining")
        
        queue_size_after = producer_service.get_queue_size()
        print(f"   Queue size after flush: {queue_size_after}")
        
        # 7. Test error handling with invalid data
        print("⚠️  Testing error handling...")
        
        # Try to send unserialized data
        class UnserializableClass:
            def __init__(self):
                self.data = "test"
            
            def __str__(self):
                raise Exception("Cannot serialize")
        
        try:
            unserialized_success = producer_service.send_message(
                topic=test_topic,
                message=UnserializableClass(),
                key="error-test"
            )
            print(f"   ✅ Error handling test: {'Handled gracefully' if not unserialized_success else 'Unexpected success'}")
        except Exception as e:
            print(f"   ✅ Error handling test: Exception caught - {str(e)}")
        
        # 8. Test message headers
        print("📋 Testing message headers...")
        
        headers_test = {
            "content-type": "application/json",
            "source": "test-suite",
            "priority": "high",
            "correlation-id": f"test-{int(time.time())}"
        }
        
        message_with_headers = {"headers_test": True, "timestamp": time.time()}
        
        print(f"   📨 Sending message with custom headers:")
        print(f"   📝 Message: {json.dumps(message_with_headers, indent=2)}")
        print(f"   📋 Headers: {json.dumps(headers_test, indent=2)}")
        
        headers_success = producer_service.send_message(
            topic=test_topic,
            message=message_with_headers,
            key="headers-test",
            headers=headers_test
        )
        
        if headers_success:
            print("   ✅ Message with headers sent successfully")
            print(f"   📤 Topic: {test_topic}, Key: headers-test")
        else:
            print("   ❌ Failed to send message with headers")
        
        # 9. Performance test
        print("⚡ Running performance test...")
        
        perf_count = 50
        perf_start = time.time()
        perf_success = 0
        
        for i in range(perf_count):
            message = {
                "perf_test": True,
                "id": i,
                "data": f"Performance test message {i}"
            }
            
            if producer_service.send_message(
                topic=test_topic,
                message=message,
                key=f"perf-{i}"
            ):
                perf_success += 1
        
        # Final flush
        producer_service.flush()
        perf_time = time.time() - perf_start
        
        msgs_per_sec = perf_success / perf_time if perf_time > 0 else 0
        print(f"✅ Performance: {perf_success}/{perf_count} messages in {perf_time:.2f}s ({msgs_per_sec:.1f} msg/s)")
        
        # 10. Cleanup test topic
        print("🧹 Cleaning up test topic...")
        topic_service.delete_topic(test_topic)
        
        print("\n" + "=" * 50)
        print("🎉 PRODUCER TEST PASSED!")
        print("=" * 50)
        print(f"📊 Summary:")
        print(f"   Basic messages: {sent_count}/{len(test_messages)}")
        print(f"   Bulk messages: {bulk_success}/{bulk_count}")
        print(f"   Performance: {msgs_per_sec:.1f} msg/s")
        print("=" * 50)
        return True
        
    except Exception as e:
        print(f"❌ Producer test failed with exception: {str(e)}")
        print("\n" + "=" * 50)
        print("💥 PRODUCER TEST FAILED!")
        print("=" * 50)
        return False
    
    finally:
        # Cleanup
        if producer_service:
            producer_service.close()
        if connection_service:
            connection_service.disconnect()


def main():
    """Main function untuk menjalankan test producer."""
    print("🧪 Kafka Producer Test - Individual")
    print("Started at:", time.strftime("%Y-%m-%d %H:%M:%S"))
    print()
    
    success = test_producer_only()
    
    print()
    print("Finished at:", time.strftime("%Y-%m-%d %H:%M:%S"))
    
    if success:
        print("✅ Test Result: PASSED")
        sys.exit(0)
    else:
        print("❌ Test Result: FAILED")
        sys.exit(1)


if __name__ == "__main__":
    main()
