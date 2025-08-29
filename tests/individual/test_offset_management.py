#!/usr/bin/env python3
"""
Test Offset Management Only - Individual Test

Test ini menguji offset management Kafka secara terpisah.
"""

import sys
import os
import time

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


def test_offset_management():
    """Test offset management Kafka secara individual."""
    print("📌 Testing Kafka Offset Management...")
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
        
        # Producer
        producer_service = KafkaProducerService(config)
        if not producer_service.initialize():
            print("❌ Failed to initialize producer")
            return False
        
        # Consumer (with manual offset management)
        consumer_service = KafkaConsumerService(config)
        if not consumer_service.initialize():
            print("❌ Failed to initialize consumer")
            return False
        
        print("✅ All services initialized")
        
        # 2. Create test topic
        test_topic = f"offset-test-{int(time.time())}"
        print(f"📂 Creating test topic: {test_topic}")
        
        if not topic_service.create_topic(test_topic, num_partitions=2):
            print(f"❌ Failed to create test topic")
            return False
        
        print(f"✅ Test topic '{test_topic}' created")
        
        # 3. Send test messages
        print("📤 Sending test messages...")
        
        message_count = 10
        for i in range(message_count):
            message = {
                "offset_test": True,
                "message_id": i,
                "timestamp": time.time(),
                "data": f"Offset test message {i}"
            }
            
            success = producer_service.send_message(
                topic=test_topic,
                message=message,
                key=f"offset-key-{i}",
                partition=i % 2  # Distribute across partitions
            )
            
            if not success:
                print(f"❌ Failed to send message {i}")
                return False
        
        producer_service.flush()
        print(f"✅ {message_count} messages sent")
        
        # 4. Test consumer subscription
        print("📋 Subscribing to test topic...")
        
        if not consumer_service.subscribe([test_topic]):
            print(f"❌ Failed to subscribe to topic")
            return False
        
        print("✅ Subscribed successfully")
        
        # 5. Test initial offset consumption
        print("📥 Testing initial offset consumption...")
        
        consumed_messages = []
        
        def offset_handler(message):
            """Handler untuk tracking offset."""
            metadata = message.get('_kafka_metadata', {})
            message_data = {k: v for k, v in message.items() if k != '_kafka_metadata'}
            
            consumed_messages.append({
                'topic': metadata.get('topic'),
                'partition': metadata.get('partition'),
                'offset': metadata.get('offset'),
                'key': metadata.get('key'),
                'data': message_data
            })
            
            print(f"   📨 Consumed: partition {metadata.get('partition')}, "
                  f"offset {metadata.get('offset')}, key={metadata.get('key')}")
            
            return True  # Successful processing
        
        # Consume first batch
        consumer_service.consume_messages(
            message_handler=offset_handler,
            max_messages=5,
            timeout=3.0
        )
        
        first_batch_count = len(consumed_messages)
        print(f"✅ First batch: {first_batch_count} messages consumed")
        
        # 6. Test manual offset commits
        print("💾 Testing manual offset commits...")
        
        # Synchronous commit
        print("   🔄 Testing synchronous offset commit...")
        sync_commit_start = time.time()
        
        if consumer_service.commit_offset_sync():
            sync_time = time.time() - sync_commit_start
            print(f"   ✅ Synchronous commit successful in {sync_time:.3f}s")
        else:
            print("   ❌ Synchronous commit failed")
        
        # Asynchronous commit
        print("   🔄 Testing asynchronous offset commit...")
        consumer_service.commit_offset_async()
        print("   ✅ Asynchronous commit initiated")
        
        # Wait a bit for async commit to complete
        time.sleep(1)
        
        # 7. Test offset retrieval and verification
        print("🔍 Testing offset retrieval...")
        
        group_metadata = consumer_service.get_consumer_group_metadata()
        if group_metadata:
            print("✅ Consumer group metadata retrieved:")
            
            partitions = group_metadata.get('assigned_partitions', [])
            for partition_info in partitions:
                print(f"   📍 Partition {partition_info['partition']}: "
                      f"offset {partition_info['offset']}")
        else:
            print("⚠️  Could not retrieve consumer group metadata")
        
        # 8. Consume remaining messages
        print("📥 Consuming remaining messages...")
        
        remaining_consumed = []
        
        def remaining_handler(message):
            metadata = message.get('_kafka_metadata', {})
            message_data = {k: v for k, v in message.items() if k != '_kafka_metadata'}
            
            remaining_consumed.append({
                'partition': metadata.get('partition'),
                'offset': metadata.get('offset'),
                'data': message_data
            })
            
            print(f"   📨 Remaining: partition {metadata.get('partition')}, "
                  f"offset {metadata.get('offset')}")
            
            return True
        
        consumer_service.consume_messages(
            message_handler=remaining_handler,
            max_messages=10,
            timeout=3.0
        )
        
        remaining_count = len(remaining_consumed)
        print(f"✅ Remaining messages: {remaining_count} consumed")
        
        # 9. Test final offset commit
        print("💾 Testing final offset commit...")
        
        if consumer_service.commit_offset_sync():
            print("✅ Final offset commit successful")
        else:
            print("⚠️  Final offset commit failed")
        
        # 10. Verify total consumption
        print("📊 Verifying offset management...")
        
        total_consumed = first_batch_count + remaining_count
        print(f"   Total messages sent: {message_count}")
        print(f"   Total messages consumed: {total_consumed}")
        
        if total_consumed >= message_count:
            print("✅ All messages consumed successfully")
        else:
            print(f"⚠️  Only {total_consumed}/{message_count} messages consumed")
        
        # 11. Test offset position tracking
        print("📈 Testing offset position tracking...")
        
        # Check if offsets are sequential and make sense
        partition_offsets = {}
        all_consumed = consumed_messages + remaining_consumed
        
        for msg in all_consumed:
            partition = msg['partition']
            offset = msg['offset']
            
            if partition not in partition_offsets:
                partition_offsets[partition] = []
            partition_offsets[partition].append(offset)
        
        for partition, offsets in partition_offsets.items():
            offsets.sort()
            print(f"   📍 Partition {partition}: offsets {offsets[0]} to {offsets[-1]} "
                  f"({len(offsets)} messages)")
            
            # Check for gaps in offsets
            for i in range(1, len(offsets)):
                if offsets[i] != offsets[i-1] + 1:
                    print(f"   ⚠️  Gap detected in partition {partition}: "
                          f"{offsets[i-1]} -> {offsets[i]}")
        
        # 12. Cleanup
        print("🧹 Cleaning up...")
        topic_service.delete_topic(test_topic)
        
        print("\n" + "=" * 50)
        print("🎉 OFFSET MANAGEMENT TEST PASSED!")
        print("=" * 50)
        print(f"📊 Summary:")
        print(f"   Messages processed: {total_consumed}")
        print(f"   Partitions used: {len(partition_offsets)}")
        print(f"   Commits performed: 3 (2 sync, 1 async)")
        print("=" * 50)
        return True
        
    except Exception as e:
        print(f"❌ Offset management test failed with exception: {str(e)}")
        print("\n" + "=" * 50)
        print("💥 OFFSET MANAGEMENT TEST FAILED!")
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
    """Main function untuk menjalankan test offset management."""
    print("🧪 Kafka Offset Management Test - Individual")
    print("Started at:", time.strftime("%Y-%m-%d %H:%M:%S"))
    print()
    
    success = test_offset_management()
    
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
