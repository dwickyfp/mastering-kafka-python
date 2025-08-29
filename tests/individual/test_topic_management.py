#!/usr/bin/env python3
"""
Test Topic Management Only - Individual Test

Test ini menguji manajemen topic Kafka secara terpisah.
"""

import sys
import os
import time

# Add src to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

from src.config import get_kafka_config
from src.services import KafkaConnectionService, TopicManagementService
from src.utils import get_logger


def test_topic_management():
    """Test manajemen topic Kafka secara individual."""
    print("📂 Testing Kafka Topic Management...")
    print("=" * 50)
    
    logger = get_logger()
    connection_service = None
    topic_service = None
    
    try:
        # 1. Setup connection
        print("🔗 Setting up Kafka connection...")
        config = get_kafka_config()
        connection_service = KafkaConnectionService(config)
        
        if not connection_service.connect():
            print("❌ Failed to connect to Kafka")
            return False
        
        print("✅ Connected to Kafka brokers")
        
        # 2. Get admin client and initialize topic service
        print("🔧 Initializing topic management service...")
        admin_client = connection_service.get_admin_client()
        if admin_client is None:
            print("❌ Failed to get admin client")
            return False
        
        topic_service = TopicManagementService(admin_client, config)
        print("✅ Topic management service initialized")
        
        # 2. List existing topics
        print("📋 Listing existing topics...")
        initial_topics = topic_service.list_topics()
        print(f"✅ Found {len(initial_topics)} existing topics")
        for topic in initial_topics:
            print(f"   📄 {topic}")
        
        # 3. Test topic creation
        test_topic = f"test-topic-{int(time.time())}"
        print(f"➕ Creating test topic: {test_topic}")
        
        success = topic_service.create_topic(
            topic_name=test_topic,
            num_partitions=3,
            replication_factor=1,
            config={"retention.ms": "86400000"}  # 1 day
        )
        
        if success:
            print(f"✅ Topic '{test_topic}' created successfully")
        else:
            print(f"❌ Failed to create topic '{test_topic}'")
            return False
        
        # 4. Verify topic exists
        print("🔍 Verifying topic exists...")
        if topic_service.topic_exists(test_topic):
            print(f"✅ Topic '{test_topic}' verified to exist")
        else:
            print(f"❌ Topic '{test_topic}' does not exist after creation")
            return False
        
        # 5. Get topic metadata
        print("📊 Getting topic metadata...")
        metadata = topic_service.get_topic_metadata(test_topic)
        if metadata:
            print(f"✅ Topic metadata retrieved:")
            print(f"   📄 Name: {metadata['name']}")
            print(f"   📊 Partitions: {metadata['partitions']}")
            print(f"   🔧 Partition details: {len(metadata['partition_details'])} partitions")
            
            for partition_id, details in metadata['partition_details'].items():
                print(f"      Partition {partition_id}: Leader={details['leader']}")
        else:
            print(f"⚠️  Could not retrieve metadata for topic '{test_topic}'")
        
        # 6. Get topic configuration
        print("⚙️  Getting topic configuration...")
        topic_config = topic_service.get_topic_config(test_topic)
        if topic_config:
            print(f"✅ Topic configuration retrieved ({len(topic_config)} settings)")
            # Show some key configurations
            key_configs = ['retention.ms', 'segment.ms', 'cleanup.policy']
            for key in key_configs:
                if key in topic_config:
                    print(f"   {key}: {topic_config[key]}")
        else:
            print(f"⚠️  Could not retrieve configuration for topic '{test_topic}'")
        
        # 7. Test creating topic with same name (should handle gracefully)
        print("🔄 Testing duplicate topic creation...")
        duplicate_success = topic_service.create_topic(
            topic_name=test_topic,
            num_partitions=3,
            replication_factor=1
        )
        if duplicate_success:
            print(f"✅ Duplicate creation handled gracefully")
        else:
            print(f"⚠️  Duplicate creation returned false (this might be expected)")
        
        # 8. Create another test topic
        test_topic2 = f"test-topic-2-{int(time.time())}"
        print(f"➕ Creating second test topic: {test_topic2}")
        
        success2 = topic_service.create_topic(
            topic_name=test_topic2,
            num_partitions=1,
            replication_factor=1
        )
        
        if success2:
            print(f"✅ Second topic '{test_topic2}' created successfully")
        
        # 9. List topics again to verify
        print("📋 Listing topics after creation...")
        final_topics = topic_service.list_topics()
        print(f"✅ Now have {len(final_topics)} topics")
        
        new_topics = set(final_topics) - set(initial_topics)
        if new_topics:
            print(f"✅ New topics created: {', '.join(new_topics)}")
        
        # 10. Test topic deletion
        print(f"🗑️  Deleting test topic: {test_topic}")
        delete_success = topic_service.delete_topic(test_topic)
        if delete_success:
            print(f"✅ Topic '{test_topic}' deleted successfully")
        else:
            print(f"❌ Failed to delete topic '{test_topic}'")
        
        # 11. Verify deletion
        time.sleep(2)  # Wait a bit for deletion to propagate
        print("🔍 Verifying topic deletion...")
        if not topic_service.topic_exists(test_topic):
            print(f"✅ Topic '{test_topic}' confirmed deleted")
        else:
            print(f"⚠️  Topic '{test_topic}' still exists after deletion")
        
        # 12. Clean up second topic
        print(f"🗑️  Cleaning up second test topic: {test_topic2}")
        topic_service.delete_topic(test_topic2)
        
        print("\n" + "=" * 50)
        print("🎉 TOPIC MANAGEMENT TEST PASSED!")
        print("=" * 50)
        return True
        
    except Exception as e:
        print(f"❌ Topic management test failed with exception: {str(e)}")
        print("\n" + "=" * 50)
        print("💥 TOPIC MANAGEMENT TEST FAILED!")
        print("=" * 50)
        return False
    
    finally:
        # Cleanup
        if connection_service:
            connection_service.disconnect()


def main():
    """Main function untuk menjalankan test topic management."""
    print("🧪 Kafka Topic Management Test - Individual")
    print("Started at:", time.strftime("%Y-%m-%d %H:%M:%S"))
    print()
    
    success = test_topic_management()
    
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
