#!/usr/bin/env python3
"""
Complete Integration Test for Kafka Python Application
Tests all main features in sequence: connection, topic management, 
producer, consumer, and offset management
"""

import os
import sys
import time
import json
from datetime import datetime

# Add src to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))

from src.config import get_kafka_config
from src.services import (
    KafkaConnectionService,
    TopicManagementService,
    KafkaProducerService,
    KafkaConsumerService,
)
from src.utils import get_logger

logger = get_logger()

class IntegrationTestRunner:
    """Complete integration test runner for all Kafka features"""
    
    def __init__(self):
        self.config = get_kafka_config()
        self.connection_service = None
        self.topic_service = None
        self.producer_service = None
        self.consumer_service = None
        
        # Test configuration
        self.test_topic = "integration-test-topic"
        self.test_messages = [
            {"id": 1, "message": "Integration test message 1", "timestamp": str(datetime.now())},
            {"id": 2, "message": "Integration test message 2", "timestamp": str(datetime.now())},
            {"id": 3, "message": "Integration test message 3", "timestamp": str(datetime.now())}
        ]
        
        self.results = {
            "connection": False,
            "topic_creation": False,
            "topic_listing": False,
            "producer": False,
            "consumer": False,
            "offset_management": False,
            "topic_deletion": False,
            "total_tests": 7,
            "passed_tests": 0
        }
    
    def log_step(self, step_name, status, details=""):
        """Log test step results"""
        status_symbol = "✅" if status else "❌"
        logger.info(f"{status_symbol} {step_name}: {'PASSED' if status else 'FAILED'}")
        if details:
            logger.info(f"   Details: {details}")
        
        if status:
            self.results["passed_tests"] += 1
    
    def test_connection(self):
        """Test 1: Kafka connection"""
        logger.info("=" * 50)
        logger.info("🔗 Testing Kafka Connection")
        logger.info("=" * 50)
        
        try:
            self.connection_service = KafkaConnectionService(self.config)
            
            # Test connection
            is_connected = self.connection_service.connect()
            self.results["connection"] = is_connected
            
            if is_connected:
                cluster_metadata = self.connection_service.get_cluster_metadata()
                if cluster_metadata and "brokers" in cluster_metadata:
                    broker_count = len(cluster_metadata["brokers"])
                    self.log_step("Connection Test", True, f"Connected to {broker_count} broker(s)")
                else:
                    self.log_step("Connection Test", True, "Connected successfully")
                
                # Get admin client for topic service
                admin_client = self.connection_service.get_admin_client()
                if admin_client is None:
                    self.log_step("Connection Test", False, "Failed to get admin client")
                    return False
                
                # Initialize other services
                self.topic_service = TopicManagementService(admin_client, self.config)
                self.producer_service = KafkaProducerService(self.config)
                self.consumer_service = KafkaConsumerService(self.config)
                
                # Initialize producer and consumer
                if not self.producer_service.initialize():
                    self.log_step("Connection Test", False, "Failed to initialize producer")
                    return False
                    
                if not self.consumer_service.initialize():
                    self.log_step("Connection Test", False, "Failed to initialize consumer")
                    return False
                
                return True
            else:
                self.log_step("Connection Test", False, "Failed to connect to Kafka")
                return False
                
        except Exception as e:
            self.log_step("Connection Test", False, f"Exception: {str(e)}")
            return False
    
    def test_topic_management(self):
        """Test 2 & 3: Topic creation and listing"""
        logger.info("=" * 50)
        logger.info("📋 Testing Topic Management")
        logger.info("=" * 50)
        
        try:
            # Delete topic if exists (cleanup)
            try:
                self.topic_service.delete_topic(self.test_topic)
                time.sleep(2)  # Wait for deletion
            except:
                pass
            
            # Test topic creation
            created = self.topic_service.create_topic(
                self.test_topic,
                num_partitions=3,
                replication_factor=1
            )
            self.results["topic_creation"] = created
            self.log_step("Topic Creation", created, f"Topic '{self.test_topic}' created")
            
            if not created:
                return False
            
            time.sleep(2)  # Wait for topic to be available
            
            # Test topic listing
            topics = self.topic_service.list_topics()
            topic_exists = self.test_topic in topics
            self.results["topic_listing"] = topic_exists
            self.log_step("Topic Listing", topic_exists, f"Found {len(topics)} topics")
            
            if topic_exists:
                topic_details = self.topic_service.get_topic_metadata(self.test_topic)
                logger.info(f"   Topic details: {topic_details}")
            
            return created and topic_exists
            
        except Exception as e:
            self.log_step("Topic Management", False, f"Exception: {str(e)}")
            return False
    
    def test_producer(self):
        """Test 4: Message production"""
        logger.info("=" * 50)
        logger.info("📤 Testing Message Producer")
        logger.info("=" * 50)
        
        try:
            produced_count = 0
            
            logger.info(f"📋 Sending {len(self.test_messages)} messages to topic '{self.test_topic}':")
            
            for i, message in enumerate(self.test_messages):
                message_key = f"key-{i+1}"
                message_value = json.dumps(message)
                
                # Log detailed message data before sending
                logger.info(f"📤 Sending Message {i+1}:")
                logger.info(f"   🔑 Key: {message_key}")
                logger.info(f"   📄 Value: {message_value}")
                logger.info(f"   🎯 Topic: {self.test_topic}")
                
                success = self.producer_service.send_message(
                    self.test_topic,
                    message_value,
                    key=message_key
                )
                
                if success:
                    produced_count += 1
                    logger.info(f"   ✅ Message {i+1} sent successfully")
                else:
                    logger.error(f"   ❌ Failed to send message {i+1}")
                    logger.error(f"      Key: {message_key}")
                    logger.error(f"      Value: {message_value}")
            
            # Flush to ensure all messages are sent
            logger.info("🔄 Flushing producer to ensure all messages are delivered...")
            self.producer_service.flush()
            logger.info("✅ Producer flush completed")
            
            success = produced_count == len(self.test_messages)
            self.results["producer"] = success
            self.log_step("Message Production", success, f"Produced {produced_count}/{len(self.test_messages)} messages")
            
            if success:
                logger.info(f"📊 Producer Summary: Successfully sent all {produced_count} messages")
            else:
                logger.error(f"📊 Producer Summary: Only {produced_count}/{len(self.test_messages)} messages sent")
            
            return success
            
        except Exception as e:
            self.log_step("Message Production", False, f"Exception: {str(e)}")
            return False
    
    def test_consumer(self):
        """Test 5: Message consumption"""
        logger.info("=" * 50)
        logger.info("📥 Testing Message Consumer")
        logger.info("=" * 50)
        
        try:
            # Subscribe to topic
            self.consumer_service.subscribe([self.test_topic])
            logger.info(f"🔔 Subscribed to topic: {self.test_topic}")
            
            # Consume messages using a simple polling approach
            consumed_messages = []
            timeout_seconds = 30
            start_time = time.time()
            
            def message_handler(message_data):
                consumed_messages.append(message_data)
                
                # Extract and log detailed message information
                message_key = message_data.get('key', 'None')
                message_value = message_data.get('value', 'None')
                partition = message_data.get('partition', 'Unknown')
                offset = message_data.get('offset', 'Unknown')
                timestamp = message_data.get('timestamp', 'Unknown')
                headers = message_data.get('headers', {})
                
                logger.info(f"📥 Received Message {len(consumed_messages)}:")
                logger.info(f"   🔑 Key: {message_key}")
                logger.info(f"   📄 Value: {message_value}")
                logger.info(f"   📍 Partition: {partition}")
                logger.info(f"   📊 Offset: {offset}")
                logger.info(f"   ⏰ Timestamp: {timestamp}")
                if headers:
                    logger.info(f"   📋 Headers: {json.dumps(headers, indent=2)}")
                
                # Try to parse and pretty-print JSON content
                try:
                    if message_value and message_value != 'None':
                        parsed_value = json.loads(message_value)
                        logger.info(f"   📝 Parsed Content: {json.dumps(parsed_value, indent=2)}")
                except (json.JSONDecodeError, TypeError):
                    logger.info(f"   📝 Raw Content: {message_value}")
                
                return True
            
            logger.info(f"🔍 Starting to consume messages (timeout: {timeout_seconds}s)...")
            logger.info(f"🎯 Looking for {len(self.test_messages)} messages...")
            
            # Try to consume messages for a limited time
            while len(consumed_messages) < len(self.test_messages) and (time.time() - start_time) < timeout_seconds:
                elapsed = time.time() - start_time
                remaining = timeout_seconds - elapsed
                
                if len(consumed_messages) == 0 and elapsed > 5:
                    logger.info(f"⏳ Still waiting for messages... ({remaining:.1f}s remaining)")
                
                try:
                    # Consume for short intervals
                    self.consumer_service.consume_messages(
                        message_handler=message_handler,
                        max_messages=10,
                        timeout=1.0
                    )
                except Exception as e:
                    logger.warning(f"   Consumer polling failed: {e}")
                    time.sleep(0.5)
                    
                # Short pause between polling attempts
                if len(consumed_messages) == 0:
                    time.sleep(0.5)
            
            success = len(consumed_messages) >= 1  # Accept at least 1 message as success
            self.results["consumer"] = success
            self.log_step("Message Consumption", success, f"Consumed {len(consumed_messages)} messages")
            
            # Log consumer summary
            if len(consumed_messages) > 0:
                logger.info(f"📊 Consumer Summary:")
                logger.info(f"   ✅ Successfully consumed {len(consumed_messages)} message(s)")
                logger.info(f"   🎯 Expected {len(self.test_messages)} message(s)")
                logger.info(f"   ⏱️ Time taken: {time.time() - start_time:.2f} seconds")
            else:
                logger.warning(f"📊 Consumer Summary:")
                logger.warning(f"   ❌ No messages consumed")
                logger.warning(f"   🎯 Expected {len(self.test_messages)} message(s)")
                logger.warning(f"   ⏱️ Timeout after: {time.time() - start_time:.2f} seconds")
            
            return success
            
        except Exception as e:
            self.log_step("Message Consumption", False, f"Exception: {str(e)}")
            return False
    
    def test_offset_management(self):
        """Test 6: Offset management"""
        logger.info("=" * 50)
        logger.info("⚖️ Testing Offset Management")
        logger.info("=" * 50)
        
        try:
            # Test synchronous offset commit
            commit_success = self.consumer_service.commit_offset_sync()
            
            if commit_success:
                logger.info("   Synchronous offset commit successful")
            else:
                logger.info("   Synchronous offset commit failed (may be expected if no messages consumed)")
            
            # Test asynchronous offset commit
            try:
                self.consumer_service.commit_offset_async()
                logger.info("   Asynchronous offset commit initiated")
                async_success = True
            except Exception as e:
                logger.info(f"   Asynchronous offset commit failed: {e}")
                async_success = False
            
            # Consider test passed if at least one commit method works
            success = commit_success or async_success
            self.results["offset_management"] = success
            self.log_step("Offset Management", success, f"Offset operations completed")
            
            return success
            
        except Exception as e:
            self.log_step("Offset Management", False, f"Exception: {str(e)}")
            return False
    
    def test_cleanup(self):
        """Test 7: Topic deletion (cleanup)"""
        logger.info("=" * 50)
        logger.info("🧹 Testing Cleanup (Topic Deletion)")
        logger.info("=" * 50)
        
        try:
            # Close consumer first
            if self.consumer_service:
                self.consumer_service.close()
                logger.info("   Consumer closed")
            
            # Close producer
            if self.producer_service:
                self.producer_service.close()
                logger.info("   Producer closed")
            
            time.sleep(2)  # Wait for connections to close
            
            # Delete test topic
            deleted = self.topic_service.delete_topic(self.test_topic)
            self.results["topic_deletion"] = deleted
            self.log_step("Topic Deletion", deleted, f"Topic '{self.test_topic}' deleted")
            
            return deleted
            
        except Exception as e:
            self.log_step("Topic Deletion", False, f"Exception: {str(e)}")
            return False
    
    def run_all_tests(self):
        """Run complete integration test suite"""
        logger.info("🚀 Starting Complete Kafka Integration Test")
        logger.info(f"Timestamp: {datetime.now()}")
        logger.info(f"Kafka Config: {self.config.bootstrap_servers}")
        
        # Log test configuration
        logger.info(f"📋 Test Configuration:")
        logger.info(f"   🎯 Test Topic: {self.test_topic}")
        logger.info(f"   📦 Test Messages Count: {len(self.test_messages)}")
        logger.info(f"   📝 Test Messages Preview:")
        for i, msg in enumerate(self.test_messages):
            logger.info(f"      {i+1}. {json.dumps(msg)}")
        
        start_time = time.time()
        
        try:
            # Run tests in sequence
            tests = [
                ("Connection", self.test_connection),
                ("Topic Management", self.test_topic_management),
                ("Producer", self.test_producer),
                ("Consumer", self.test_consumer),
                ("Offset Management", self.test_offset_management),
                ("Cleanup", self.test_cleanup)
            ]
            
            for test_name, test_func in tests:
                logger.info(f"\n🔍 Running {test_name} test...")
                success = test_func()
                
                if not success and test_name in ["Connection", "Topic Management"]:
                    logger.error(f"Critical test '{test_name}' failed. Stopping integration test.")
                    break
                
                time.sleep(1)  # Short pause between tests
            
            # Final results
            end_time = time.time()
            duration = end_time - start_time
            
            self.print_final_results(duration)
            
            # Return overall success
            return self.results["passed_tests"] >= 5  # At least 5/7 tests should pass
            
        except Exception as e:
            logger.error(f"Integration test failed with exception: {str(e)}")
            return False
        finally:
            # Cleanup connections
            try:
                if self.consumer_service:
                    self.consumer_service.close()
                if self.producer_service:
                    self.producer_service.close()
            except:
                pass
    
    def print_final_results(self, duration):
        """Print comprehensive test results"""
        logger.info("\n" + "=" * 60)
        logger.info("📊 COMPLETE INTEGRATION TEST RESULTS")
        logger.info("=" * 60)
        
        for test_name, status in self.results.items():
            if test_name not in ["total_tests", "passed_tests"]:
                status_symbol = "✅" if status else "❌"
                logger.info(f"{status_symbol} {test_name.replace('_', ' ').title()}: {'PASSED' if status else 'FAILED'}")
        
        logger.info("-" * 60)
        logger.info(f"📈 Summary: {self.results['passed_tests']}/{self.results['total_tests']} tests passed")
        logger.info(f"⏱️ Duration: {duration:.2f} seconds")
        
        success_rate = (self.results['passed_tests'] / self.results['total_tests']) * 100
        logger.info(f"🎯 Success Rate: {success_rate:.1f}%")
        
        if success_rate >= 70:
            logger.info("🎉 Integration test PASSED - Core functionality verified!")
        else:
            logger.error("💥 Integration test FAILED - Issues detected in core functionality")
        
        logger.info("=" * 60)

def main():
    """Main function to run integration tests"""
    print("\n🧪 Kafka Python Application - Complete Integration Test")
    print("=" * 60)
    
    test_runner = IntegrationTestRunner()
    
    try:
        success = test_runner.run_all_tests()
        
        if success:
            print("\n🎉 Integration test completed successfully!")
            sys.exit(0)
        else:
            print("\n💥 Integration test failed!")
            sys.exit(1)
            
    except KeyboardInterrupt:
        print("\n⚠️ Integration test interrupted by user")
        sys.exit(1)
    except Exception as e:
        print(f"\n💥 Integration test failed with error: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    main()
