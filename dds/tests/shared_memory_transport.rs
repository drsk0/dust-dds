//! Integration tests for shared memory transport.
//!
//! These tests verify that DDS participants can communicate via shared memory
//! when both are on the same host.

#![cfg(all(feature = "rtps_shm_transport", target_os = "linux"))]

mod utils;

use std::net::IpAddr;

use dust_dds::{
    dds_async::{
        domain_participant_factory::DomainParticipantFactoryAsync,
        wait_set::{ConditionAsync, WaitSetAsync},
    },
    infrastructure::{
        qos::{DataReaderQos, DataWriterQos, QosKind},
        qos_policy::{ReliabilityQosPolicy, ReliabilityQosPolicyKind},
        sample_info::{ANY_INSTANCE_STATE, ANY_SAMPLE_STATE, ANY_VIEW_STATE},
        status::{NO_STATUS, StatusKind},
        time::{Duration, DurationKind},
        type_support::DdsType,
    },
    listener::NO_LISTENER,
    rtps_udp_transport::udp_transport::{RtpsUdpTransportParticipantFactoryBuilder, ShmConfig},
    std_runtime::{executor::Executor, timer::TimerDriver, StdRuntime},
};
use network_interface::{Addr, NetworkInterface, NetworkInterfaceConfig};

use crate::utils::domain_id_generator::TEST_DOMAIN_ID_GENERATOR;

#[derive(Clone, Debug, PartialEq, DdsType)]
struct ShmTestData {
    #[dust_dds(key)]
    id: u32,
    value: Vec<u8>,
}

/// Create a DomainParticipantFactoryAsync with shared memory transport enabled.
fn create_shm_enabled_factory() -> DomainParticipantFactoryAsync<StdRuntime> {
    let executor = Executor::new();
    let timer_driver = TimerDriver::new();
    let runtime = StdRuntime::new(executor, timer_driver);

    // Get host ID from network interface
    let interface_address = NetworkInterface::show()
        .expect("Could not scan interfaces")
        .into_iter()
        .flat_map(|i| {
            i.addr
                .into_iter()
                .filter(|a| matches!(a, Addr::V4(v4) if !v4.ip.is_loopback()))
        })
        .next();

    let host_id = if let Some(interface) = interface_address {
        match interface.ip() {
            IpAddr::V4(a) => a.octets(),
            IpAddr::V6(_) => [0; 4],
        }
    } else {
        [0; 4]
    };

    let app_id = std::process::id().to_ne_bytes();

    // Create transport with SHM enabled
    let shm_config = ShmConfig {
        host_id,
        capacity: 64,
        slot_size: 16 * 1024, // 16KB slots
    };

    let transport = RtpsUdpTransportParticipantFactoryBuilder::new()
        .shm_config(shm_config)
        .build()
        .expect("Failed to build transport factory");

    DomainParticipantFactoryAsync::new(runtime, app_id, host_id, transport)
}

#[test]
fn shm_transport_write_read_single_participant() {
    // Test basic write/read within a single participant using SHM-enabled transport.
    // This verifies the transport can be created and used.
    let domain_id = TEST_DOMAIN_ID_GENERATOR.generate_unique_domain_id();
    let factory = create_shm_enabled_factory();

    dust_dds::std_runtime::executor::block_on(async {
        let participant = factory
            .create_participant(domain_id, QosKind::Default, NO_LISTENER, NO_STATUS)
            .await
            .expect("Failed to create participant");

        let topic = participant
            .create_topic::<ShmTestData>(
                "ShmTestTopic",
                "ShmTestData",
                QosKind::Default,
                NO_LISTENER,
                NO_STATUS,
            )
            .await
            .expect("Failed to create topic");

        let publisher = participant
            .create_publisher(QosKind::Default, NO_LISTENER, NO_STATUS)
            .await
            .expect("Failed to create publisher");

        let writer_qos = DataWriterQos {
            reliability: ReliabilityQosPolicy {
                kind: ReliabilityQosPolicyKind::Reliable,
                max_blocking_time: DurationKind::Finite(Duration::new(1, 0)),
            },
            ..Default::default()
        };
        let writer = publisher
            .create_datawriter(&topic, QosKind::Specific(writer_qos), NO_LISTENER, NO_STATUS)
            .await
            .expect("Failed to create writer");

        let subscriber = participant
            .create_subscriber(QosKind::Default, NO_LISTENER, NO_STATUS)
            .await
            .expect("Failed to create subscriber");

        let reader_qos = DataReaderQos {
            reliability: ReliabilityQosPolicy {
                kind: ReliabilityQosPolicyKind::Reliable,
                max_blocking_time: DurationKind::Finite(Duration::new(1, 0)),
            },
            ..Default::default()
        };
        let reader = subscriber
            .create_datareader::<ShmTestData>(
                &topic,
                QosKind::Specific(reader_qos),
                NO_LISTENER,
                NO_STATUS,
            )
            .await
            .expect("Failed to create reader");

        // Wait for writer to match reader
        let cond = writer.get_statuscondition();
        cond.set_enabled_statuses(&[StatusKind::PublicationMatched])
            .await
            .unwrap();
        let mut wait_set = WaitSetAsync::new();
        wait_set
            .attach_condition(ConditionAsync::StatusCondition(cond))
            .await
            .unwrap();
        wait_set.wait().await.unwrap();

        // Write data
        let test_data = ShmTestData {
            id: 42,
            value: vec![1, 2, 3, 4, 5],
        };
        writer.write(test_data.clone(), None).await.unwrap();

        // Wait for data to be available
        let cond = reader.get_statuscondition();
        cond.set_enabled_statuses(&[StatusKind::DataAvailable])
            .await
            .unwrap();
        let mut reader_wait_set = WaitSetAsync::new();
        reader_wait_set
            .attach_condition(ConditionAsync::StatusCondition(cond))
            .await
            .unwrap();
        reader_wait_set.wait().await.unwrap();

        // Read and verify
        let samples = reader
            .take(10, ANY_SAMPLE_STATE, ANY_VIEW_STATE, ANY_INSTANCE_STATE)
            .await
            .unwrap();

        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].data.as_ref().unwrap(), &test_data);
    });
}

#[test]
fn shm_transport_two_participants_same_factory() {
    // Test communication between two participants created from the same factory.
    // Both participants will have SHM enabled and should be able to communicate.
    let domain_id = TEST_DOMAIN_ID_GENERATOR.generate_unique_domain_id();
    let factory = create_shm_enabled_factory();

    dust_dds::std_runtime::executor::block_on(async {
        // Create publisher participant
        let pub_participant = factory
            .create_participant(domain_id, QosKind::Default, NO_LISTENER, NO_STATUS)
            .await
            .expect("Failed to create publisher participant");

        let pub_topic = pub_participant
            .create_topic::<ShmTestData>(
                "ShmTwoParticipantsTopic",
                "ShmTestData",
                QosKind::Default,
                NO_LISTENER,
                NO_STATUS,
            )
            .await
            .expect("Failed to create topic");

        let publisher = pub_participant
            .create_publisher(QosKind::Default, NO_LISTENER, NO_STATUS)
            .await
            .expect("Failed to create publisher");

        let writer_qos = DataWriterQos {
            reliability: ReliabilityQosPolicy {
                kind: ReliabilityQosPolicyKind::Reliable,
                max_blocking_time: DurationKind::Finite(Duration::new(1, 0)),
            },
            ..Default::default()
        };
        let writer = publisher
            .create_datawriter(&pub_topic, QosKind::Specific(writer_qos), NO_LISTENER, NO_STATUS)
            .await
            .expect("Failed to create writer");

        // Create subscriber participant
        let sub_participant = factory
            .create_participant(domain_id, QosKind::Default, NO_LISTENER, NO_STATUS)
            .await
            .expect("Failed to create subscriber participant");

        let sub_topic = sub_participant
            .create_topic::<ShmTestData>(
                "ShmTwoParticipantsTopic",
                "ShmTestData",
                QosKind::Default,
                NO_LISTENER,
                NO_STATUS,
            )
            .await
            .expect("Failed to create topic");

        let subscriber = sub_participant
            .create_subscriber(QosKind::Default, NO_LISTENER, NO_STATUS)
            .await
            .expect("Failed to create subscriber");

        let reader_qos = DataReaderQos {
            reliability: ReliabilityQosPolicy {
                kind: ReliabilityQosPolicyKind::Reliable,
                max_blocking_time: DurationKind::Finite(Duration::new(1, 0)),
            },
            ..Default::default()
        };
        let reader = subscriber
            .create_datareader::<ShmTestData>(
                &sub_topic,
                QosKind::Specific(reader_qos),
                NO_LISTENER,
                NO_STATUS,
            )
            .await
            .expect("Failed to create reader");

        // Wait for writer to discover reader
        let cond = writer.get_statuscondition();
        cond.set_enabled_statuses(&[StatusKind::PublicationMatched])
            .await
            .unwrap();
        let mut wait_set = WaitSetAsync::new();
        wait_set
            .attach_condition(ConditionAsync::StatusCondition(cond))
            .await
            .unwrap();
        wait_set.wait().await.unwrap();

        // Write multiple samples
        for i in 0..5 {
            let test_data = ShmTestData {
                id: i,
                value: vec![i as u8; 100],
            };
            writer.write(test_data, None).await.unwrap();
        }

        // Wait for data to be available
        let cond = reader.get_statuscondition();
        cond.set_enabled_statuses(&[StatusKind::DataAvailable])
            .await
            .unwrap();
        let mut reader_wait_set = WaitSetAsync::new();
        reader_wait_set
            .attach_condition(ConditionAsync::StatusCondition(cond))
            .await
            .unwrap();
        reader_wait_set.wait().await.unwrap();

        // Read and verify all samples
        let samples = reader
            .take(10, ANY_SAMPLE_STATE, ANY_VIEW_STATE, ANY_INSTANCE_STATE)
            .await
            .unwrap();

        assert_eq!(samples.len(), 5);
        for (i, sample) in samples.iter().enumerate() {
            let data = sample.data.as_ref().unwrap();
            assert_eq!(data.id, i as u32);
            assert_eq!(data.value, vec![i as u8; 100]);
        }
    });
}

#[test]
fn shm_transport_large_message() {
    // Test that large messages work with SHM transport.
    // The default slot_size is 16KB, so messages up to that size should work.
    let domain_id = TEST_DOMAIN_ID_GENERATOR.generate_unique_domain_id();
    let factory = create_shm_enabled_factory();

    dust_dds::std_runtime::executor::block_on(async {
        let participant = factory
            .create_participant(domain_id, QosKind::Default, NO_LISTENER, NO_STATUS)
            .await
            .expect("Failed to create participant");

        let topic = participant
            .create_topic::<ShmTestData>(
                "ShmLargeMessageTopic",
                "ShmTestData",
                QosKind::Default,
                NO_LISTENER,
                NO_STATUS,
            )
            .await
            .expect("Failed to create topic");

        let publisher = participant
            .create_publisher(QosKind::Default, NO_LISTENER, NO_STATUS)
            .await
            .expect("Failed to create publisher");

        let writer_qos = DataWriterQos {
            reliability: ReliabilityQosPolicy {
                kind: ReliabilityQosPolicyKind::Reliable,
                max_blocking_time: DurationKind::Finite(Duration::new(1, 0)),
            },
            ..Default::default()
        };
        let writer = publisher
            .create_datawriter(&topic, QosKind::Specific(writer_qos), NO_LISTENER, NO_STATUS)
            .await
            .expect("Failed to create writer");

        let subscriber = participant
            .create_subscriber(QosKind::Default, NO_LISTENER, NO_STATUS)
            .await
            .expect("Failed to create subscriber");

        let reader_qos = DataReaderQos {
            reliability: ReliabilityQosPolicy {
                kind: ReliabilityQosPolicyKind::Reliable,
                max_blocking_time: DurationKind::Finite(Duration::new(1, 0)),
            },
            ..Default::default()
        };
        let reader = subscriber
            .create_datareader::<ShmTestData>(
                &topic,
                QosKind::Specific(reader_qos),
                NO_LISTENER,
                NO_STATUS,
            )
            .await
            .expect("Failed to create reader");

        // Wait for match
        let cond = writer.get_statuscondition();
        cond.set_enabled_statuses(&[StatusKind::PublicationMatched])
            .await
            .unwrap();
        let mut wait_set = WaitSetAsync::new();
        wait_set
            .attach_condition(ConditionAsync::StatusCondition(cond))
            .await
            .unwrap();
        wait_set.wait().await.unwrap();

        // Write a large message (10KB)
        let large_data = ShmTestData {
            id: 1,
            value: vec![0xAB; 10 * 1024],
        };
        writer.write(large_data.clone(), None).await.unwrap();

        // Wait for data
        let cond = reader.get_statuscondition();
        cond.set_enabled_statuses(&[StatusKind::DataAvailable])
            .await
            .unwrap();
        let mut reader_wait_set = WaitSetAsync::new();
        reader_wait_set
            .attach_condition(ConditionAsync::StatusCondition(cond))
            .await
            .unwrap();
        reader_wait_set.wait().await.unwrap();

        // Read and verify
        let samples = reader
            .take(10, ANY_SAMPLE_STATE, ANY_VIEW_STATE, ANY_INSTANCE_STATE)
            .await
            .unwrap();

        assert_eq!(samples.len(), 1);
        let received = samples[0].data.as_ref().unwrap();
        assert_eq!(received.id, large_data.id);
        assert_eq!(received.value.len(), large_data.value.len());
        assert_eq!(received.value, large_data.value);
    });
}
