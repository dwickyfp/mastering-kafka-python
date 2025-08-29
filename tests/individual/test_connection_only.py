#!/usr/bin/env python3
"""
Test Connection Only - Individual Test

Test ini hanya menguji koneksi ke Kafka tanpa operasi lainnya.
"""

import sys
import os
import time

# Add src to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

from src.config import get_kafka_config
from src.services import KafkaConnectionService
from src.utils import get_logger


def test_connection_only():
    """Test koneksi Kafka secara individual."""
    print("🔗 Testing Kafka Connection...")
    print("=" * 50)
    
    logger = get_logger()
    
    try:
        # 1. Load configuration
        print("📋 Loading Kafka configuration...")
        config = get_kafka_config()
        print(f"✅ Configuration loaded: {config.bootstrap_servers}")
        
        # 2. Create connection service
        print("🔧 Creating connection service...")
        connection_service = KafkaConnectionService(config)
        print("✅ Connection service created")
        
        # 3. Test connection
        print("🚀 Testing connection to Kafka brokers...")
        start_time = time.time()
        
        if connection_service.connect():
            connection_time = time.time() - start_time
            print(f"✅ Connection successful in {connection_time:.2f} seconds")
            
            # 4. Test connection status
            print("🔍 Checking connection status...")
            status = connection_service.check_connection_status()
            print(f"✅ Connection status: {'Active' if status else 'Inactive'}")
            
            # 5. Get cluster metadata
            print("📊 Retrieving cluster metadata...")
            metadata = connection_service.get_cluster_metadata()
            
            if metadata:
                print(f"✅ Cluster ID: {metadata.get('cluster_id', 'Unknown')}")
                print(f"✅ Number of brokers: {len(metadata.get('brokers', {}))}")
                print(f"✅ Number of topics: {len(metadata.get('topics', []))}")
                
                # Show broker details
                brokers = metadata.get('brokers', {})
                for broker_id, broker_info in brokers.items():
                    print(f"   📍 Broker {broker_id}: {broker_info['host']}:{broker_info['port']}")
            else:
                print("⚠️  Could not retrieve cluster metadata")
            
            # 6. Get broker list
            print("🌐 Getting broker list...")
            broker_list = connection_service.get_broker_list()
            if broker_list:
                print(f"✅ Broker addresses: {', '.join(broker_list)}")
            else:
                print("⚠️  No brokers found")
            
            # 7. Test multiple status checks
            print("🔄 Testing multiple status checks...")
            for i in range(3):
                status = connection_service.check_connection_status()
                print(f"   Check {i+1}: {'✅ Connected' if status else '❌ Disconnected'}")
                time.sleep(1)
            
            # 8. Cleanup
            print("🧹 Cleaning up connection...")
            connection_service.disconnect()
            print("✅ Connection closed successfully")
            
            print("\n" + "=" * 50)
            print("🎉 CONNECTION TEST PASSED!")
            print("=" * 50)
            assert True  # Test passed
            
        else:
            print("❌ Failed to connect to Kafka brokers")
            print("\n" + "=" * 50)
            print("💥 CONNECTION TEST FAILED!")
            print("=" * 50)
            assert False, "Failed to connect to Kafka brokers"
            
    except Exception as e:
        print(f"❌ Connection test failed with exception: {str(e)}")
        print("\n" + "=" * 50)
        print("💥 CONNECTION TEST FAILED!")
        print("=" * 50)
        assert False, f"Connection test failed with exception: {str(e)}"


def main():
    """Main function untuk menjalankan test connection."""
    print("🧪 Kafka Connection Test - Individual")
    print("Started at:", time.strftime("%Y-%m-%d %H:%M:%S"))
    print()
    
    success = test_connection_only()
    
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
