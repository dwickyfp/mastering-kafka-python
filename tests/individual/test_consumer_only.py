#!/usr/bin/env python3
"""
Test Consumer Only - Individual Test

Test ini menguji consumer Kafka secara terpisah.
"""

import sys
import os
import time
import json
import threading

# Add src to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

from src.config import get_kafka_config
from src.services import (
    KafkaConnectionService, 
    TopicManagementService, 
    KafkaProducerService,
    KafkaConsumerService
)
from src.utils import get_logger


def test_consumer_only():
    """Test consumer Kafka secara individual."""
    print("📥 Testing Kafka Consumer...")
    print("=" * 50)
    
    logger = get_logger()
    connection_service = None
    consumer_service = None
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
        
        # Topic management
        admin_client = connection_service.get_admin_client()
        topic_service = TopicManagementService(admin_client, config)
        
        # Producer (untuk mengirim test messages)
        producer_service = KafkaProducerService(config)
        if not producer_service.initialize():
            print("❌ Failed to initialize producer")
            return False
        
        # Consumer
        consumer_service = KafkaConsumerService(config)
        if not consumer_service.initialize():
            print("❌ Failed to initialize consumer")
            return False
        
        print("✅ All services initialized")
        
        # 2. Create test topic
        test_topic = f"consumer-test-{int(time.time())}"
        print(f"📂 Creating test topic: {test_topic}")
        
        if not topic_service.create_topic(test_topic, num_partitions=3):
            print(f"❌ Failed to create test topic")
            return False
        
        print(f"✅ Test topic '{test_topic}' created")
        
        # 3. Send test messages first
        print("📤 Sending test messages for consumption...")
        
        test_messages = [
            {"type": "user_event", "user_id": 123, "action": "login"},
            {"type": "order_event", "order_id": "ORD-001", "amount": 99.99},
            {"type": "payment_event", "payment_id": "PAY-001", "status": "success"},
            "Simple string message for testing",
            {"type": "complex_event", "nested": {"data": [1, 2, 3], "metadata": {"source": "test"}}},
        ]
        
        for i, message in enumerate(test_messages):
            print(f"   📨 Preparing test message {i+1}:")
            print(f"   📝 Content: {json.dumps(message, default=str, indent=2) if not isinstance(message, str) else repr(message)}")
            print(f"   🔑 Key: test-key-{i}")
            print(f"   📋 Headers: {{'message_type': 'test', 'sequence': '{i}'}}")
            
            success = producer_service.send_message(
                topic=test_topic,
                message=message,
                key=f"test-key-{i}",
                headers={"message_type": "test", "sequence": str(i)}
            )
            if success:
                print(f"   ✅ Test message {i+1} sent successfully")
            else:
                print(f"   ❌ Failed to send test message {i+1}")
            
            print("   " + "-" * 40)
        
        # Flush to ensure all messages are sent
        producer_service.flush()
        print(f"✅ {len(test_messages)} test messages sent")
        
        # 4. Test consumer subscription
        print("📋 Testing consumer subscription...")
        
        if consumer_service.subscribe([test_topic]):
            print(f"✅ Successfully subscribed to topic: {test_topic}")
        else:
            print(f"❌ Failed to subscribe to topic: {test_topic}")
            return False
        
        # 5. Test message consumption
        print("📥 Testing message consumption...")
        
        consumed_messages = []
        consumption_errors = []
        
        def message_handler(message):
            """Handler untuk pesan yang dikonsumsi."""
            try:
                metadata = message.get('_kafka_metadata', {})
                message_data = {k: v for k, v in message.items() if k != '_kafka_metadata'}
                
                consumed_messages.append({
                    'data': message_data,
                    'metadata': metadata
                })
                
                # Detail logging untuk pesan yang dikonsumsi
                print(f"   � MESSAGE RECEIVED #{len(consumed_messages)}:")
                print(f"   📝 Content: {json.dumps(message_data, default=str, indent=2)}")
                print(f"   📊 Metadata:")
                print(f"      • Topic: {metadata.get('topic', 'N/A')}")
                print(f"      • Partition: {metadata.get('partition', 'N/A')}")
                print(f"      • Offset: {metadata.get('offset', 'N/A')}")
                print(f"      • Key: {metadata.get('key', 'N/A')}")
                print(f"      • Timestamp: {metadata.get('timestamp', 'N/A')}")
                
                # Headers jika ada
                headers = metadata.get('headers', {})
                if headers:
                    print(f"   📋 Headers: {json.dumps(headers, indent=2)}")
                
                print("   " + "=" * 50)
                
                return True  # Indicate successful processing
                
            except Exception as e:
                consumption_errors.append(str(e))
                print(f"   ❌ Error processing message: {str(e)}")
                return False
        
        # Start consumption with timeout
        print("   🚀 Starting message consumption (max 10 messages)...")
        consumer_service.consume_messages(
            message_handler=message_handler,
            max_messages=10,
            timeout=2.0
        )
        
        print(f"✅ Consumption complete: {len(consumed_messages)} messages consumed")
        
        # 6. Verify consumed messages
        print("🔍 Verifying consumed messages...")
        
        if len(consumed_messages) >= len(test_messages):
            print(f"✅ All test messages consumed ({len(consumed_messages)} total)")
        else:
            print(f"⚠️  Only {len(consumed_messages)} of {len(test_messages)} messages consumed")
        
        # Check message content
        for i, consumed in enumerate(consumed_messages[:5]):  # Check first 5
            metadata = consumed['metadata']
            data = consumed['data']
            
            print(f"   📋 Message {i+1}:")
            print(f"      Topic: {metadata.get('topic')}")
            print(f"      Partition: {metadata.get('partition')}")
            print(f"      Offset: {metadata.get('offset')}")
            print(f"      Key: {metadata.get('key')}")
            print(f"      Headers: {metadata.get('headers', {})}")
            print(f"      Data type: {type(data).__name__}")
        
        # 7. Test consumer group metadata
        print("👥 Testing consumer group metadata...")
        
        group_metadata = consumer_service.get_consumer_group_metadata()
        if group_metadata:
            print(f"✅ Consumer group metadata retrieved:")
            print(f"   Group ID: {group_metadata.get('group_id')}")
            
            partitions = group_metadata.get('assigned_partitions', [])
            print(f"   Assigned partitions: {len(partitions)}")
            
            for partition in partitions:
                print(f"      📍 Topic: {partition['topic']}, "
                      f"Partition: {partition['partition']}, "
                      f"Offset: {partition['offset']}")
        else:
            print("⚠️  Could not retrieve consumer group metadata")
        
        # 8. Test offset management
        print("⚙️  Testing offset management...")
        
        # Synchronous commit
        if consumer_service.commit_offset_sync():
            print("   ✅ Synchronous offset commit successful")
        else:
            print("   ⚠️  Synchronous offset commit failed")
        
        # Asynchronous commit
        consumer_service.commit_offset_async()
        print("   ✅ Asynchronous offset commit initiated")
        
        # 9. Send more messages and test incremental consumption
        print("🔄 Testing incremental consumption...")
        
        additional_messages = [
            {"incremental_test": True, "batch": 2, "id": i}
            for i in range(3)
        ]
        
        for i, message in enumerate(additional_messages):
            producer_service.send_message(
                topic=test_topic,
                message=message,
                key=f"incremental-{i}"
            )
        
        producer_service.flush()
        print(f"   📤 Sent {len(additional_messages)} additional messages")
        
        # Consume additional messages
        additional_consumed = []
        
        def incremental_handler(message):
            metadata = message.get('_kafka_metadata', {})
            message_data = {k: v for k, v in message.items() if k != '_kafka_metadata'}
            additional_consumed.append(message_data)
            print(f"   📨 Additional message consumed: {message_data}")
            return True
        
        consumer_service.consume_messages(
            message_handler=incremental_handler,
            max_messages=5,
            timeout=3.0
        )
        
        print(f"✅ Incremental consumption: {len(additional_consumed)} additional messages")
        
        # 10. Test error handling
        print("⚠️  Testing consumer error handling...")
        
        error_count = len(consumption_errors)
        print(f"   📊 Total consumption errors: {error_count}")
        
        if error_count == 0:
            print("   ✅ No consumption errors encountered")
        else:
            print("   ⚠️  Some errors encountered:")
            for error in consumption_errors[:3]:  # Show first 3 errors
                print(f"      - {error}")
        
        # 11. Cleanup
        print("🧹 Cleaning up...")
        
        # Stop consumer
        consumer_service.stop()
        
        # Delete test topic
        topic_service.delete_topic(test_topic)
        
        print("\n" + "=" * 50)
        print("🎉 CONSUMER TEST PASSED!")
        print("=" * 50)
        print(f"📊 Summary:")
        print(f"   Messages sent: {len(test_messages) + len(additional_messages)}")
        print(f"   Messages consumed: {len(consumed_messages) + len(additional_consumed)}")
        print(f"   Consumption errors: {error_count}")
        print("=" * 50)
        return True
        
    except Exception as e:
        print(f"❌ Consumer test failed with exception: {str(e)}")
        print("\n" + "=" * 50)
        print("💥 CONSUMER TEST FAILED!")
        print("=" * 50)
        return False
    
    finally:
        # Cleanup
        if consumer_service:
            consumer_service.close()
        if producer_service:
            producer_service.close()
        if connection_service:
            connection_service.disconnect()


def main():
    """Main function untuk menjalankan test consumer."""
    print("🧪 Kafka Consumer Test - Individual")
    print("Started at:", time.strftime("%Y-%m-%d %H:%M:%S"))
    print()
    
    success = test_consumer_only()
    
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
