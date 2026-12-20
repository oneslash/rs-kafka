//! Error struct and methods

use std::{io, result, sync::Arc};

#[cfg(any(feature = "rustls", feature = "openssl"))]
use std::path::PathBuf;
use thiserror::Error;

pub type Result<T> = result::Result<T, Error>;

#[non_exhaustive]
#[derive(Debug, Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] io::Error),

    #[cfg(any(feature = "rustls", feature = "openssl"))]
    #[error(transparent)]
    Tls(#[from] TlsError),

    #[cfg(feature = "snappy")]
    #[error(transparent)]
    InvalidSnappy(#[from] ::snap::Error),

    /// An error as reported by a remote Kafka server
    #[error("Kafka Error ({0:?})")]
    Kafka(KafkaCode),

    /// An error when transmitting a request for a particular topic and partition.
    /// Contains the topic and partition of the request that failed,
    /// and the error code as reported by the Kafka server, respectively.
    #[error("Topic Partition Error ({topic_name:?}, {partition_id:?}, {error_code:?})")]
    TopicPartitionError {
        topic_name: String,
        partition_id: i32,
        error_code: KafkaCode,
    },

    /// Failure to correctly parse the server response due to an
    /// unsupported record batch magic or protocol version.
    #[error("Unsupported protocol version")]
    UnsupportedProtocol,

    /// The broker does not support a compatible version of the requested API.
    #[error(
        "Unsupported API version for api_key={api_key} (broker supports {broker_min}..={broker_max})"
    )]
    UnsupportedApiVersion {
        api_key: i16,
        broker_min: i16,
        broker_max: i16,
    },

    /// Failure to correctly parse the server response by this library
    /// due to an unsupported compression format of the data
    #[error("Unsupported compression format")]
    UnsupportedCompression,

    /// Failure to decode a response due to an insufficient number of bytes available
    #[error("Unexpected EOF")]
    UnexpectedEOF,

    /// Failure to decode or encode a response or request respectively
    #[error("Encoding/Decoding Error")]
    CodecError,

    /// The broker response does not belong to the request sent on this connection.
    #[error("Correlation ID mismatch (expected {expected}, received {actual})")]
    CorrelationIdMismatch { expected: i32, actual: i32 },

    /// Failure to decode compressed payload because the decompressed
    /// size exceeds the configured client-side limit.
    #[error("Decompressed payload exceeds configured limit of {limit} bytes")]
    DecompressionLimitExceeded { limit: usize },

    /// Failure to decode a string into a valid utf8 byte sequence
    #[error("String decoding error")]
    StringDecodeError,

    /// Unable to reach any host
    #[error("No host reachable")]
    NoHostReachable,

    /// Unable to set up `Consumer` due to missing topic assignments
    #[error("No topic assigned")]
    NoTopicsAssigned,

    /// An invalid user-provided duration
    #[error("Invalid duration")]
    InvalidDuration,

    #[error(transparent)]
    ArcSelf(#[from] Arc<Self>),

    #[error("Operation requires offset storage but no offset storage was set")]
    UnsetOffsetStorage,

    #[error("Operation requires group id but no group was set")]
    UnsetGroupId,
}

#[cfg(any(feature = "rustls", feature = "openssl"))]
#[derive(Debug, Error)]
pub enum TlsError {
    #[error(
        "TLS configuration has no trusted root certificates; provide CA certificates or enable native roots"
    )]
    NoRootCertificates,

    #[error("no certificates found in PEM input")]
    NoCertificatesFound,

    #[error("no private key found in PEM input")]
    NoPrivateKeyFound,

    #[error(
        "client authentication is incomplete; provide both a certificate chain and a private key"
    )]
    IncompleteClientAuthConfig,

    #[error("invalid server name for TLS SNI/hostname verification")]
    InvalidServerName,

    #[error("failed to read CA certificate file {0:?}")]
    CaCertReadFailed(PathBuf, #[source] io::Error),

    #[error("failed to parse CA certificates from PEM")]
    CaCertParseFailed(#[source] io::Error),

    #[error("failed to read client certificate file {0:?}")]
    ClientCertReadFailed(PathBuf, #[source] io::Error),

    #[error("failed to parse client certificate(s) from PEM")]
    ClientCertParseFailed(#[source] io::Error),

    #[error("failed to read client private key file {0:?}")]
    ClientKeyReadFailed(PathBuf, #[source] io::Error),

    #[error("failed to parse client private key from PEM")]
    ClientKeyParseFailed(#[source] io::Error),

    #[error("failed to build TLS verifier")]
    VerifierBuildFailed(#[source] Box<dyn std::error::Error + Send + Sync>),

    #[error("failed to configure client authentication")]
    ClientAuthConfigFailed(#[source] Box<dyn std::error::Error + Send + Sync>),

    #[error("failed to create TLS client configuration")]
    ClientConfigFailed(#[source] Box<dyn std::error::Error + Send + Sync>),

    #[error("TLS handshake failed")]
    HandshakeFailed(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// Various errors reported by a remote Kafka server (Apache Kafka 4.4 protocol error codes).
/// See also [Kafka Protocol Errors](https://kafka.apache.org/protocol.html#protocol_error_codes).
#[non_exhaustive]
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum KafkaCode {
    /// An unexpected server error (`UNKNOWN_SERVER_ERROR`, -1).
    Unknown,
    /// The requested offset is outside the range of offsets maintained by the server (1).
    OffsetOutOfRange,
    /// Message contents do not match CRC or message is otherwise corrupt (`CORRUPT_MESSAGE`, 2).
    CorruptMessage,
    /// This server does not host this topic-partition (`UNKNOWN_TOPIC_OR_PARTITION`, 3).
    UnknownTopicOrPartition,
    /// The requested fetch size is invalid (`INVALID_FETCH_SIZE`, 4).
    InvalidMessageSize,
    /// There is no leader for this topic-partition (`LEADER_NOT_AVAILABLE`, 5).
    LeaderNotAvailable,
    /// This server is not the leader or follower for this partition (`NOT_LEADER_OR_FOLLOWER`, 6).
    NotLeaderForPartition,
    /// The request timed out (`REQUEST_TIMED_OUT`, 7).
    RequestTimedOut,
    /// The broker is not available (`BROKER_NOT_AVAILABLE`, 8).
    BrokerNotAvailable,
    /// The replica is not available for the requested topic-partition (`REPLICA_NOT_AVAILABLE`, 9).
    ReplicaNotAvailable,
    /// The message exceeds the server's maximum message size (`MESSAGE_TOO_LARGE`, 10).
    MessageSizeTooLarge,
    /// The controller moved to another broker (`STALE_CONTROLLER_EPOCH`, 11).
    StaleControllerEpoch,
    /// The metadata field of the offset request was too large (`OFFSET_METADATA_TOO_LARGE`, 12).
    OffsetMetadataTooLarge,
    /// The server disconnected before a response was received (`NETWORK_EXCEPTION`, 13).
    NetworkException,
    /// The coordinator is loading and cannot process requests (`COORDINATOR_LOAD_IN_PROGRESS`, 14).
    GroupLoadInProgress,
    /// The coordinator is not available (`COORDINATOR_NOT_AVAILABLE`, 15).
    GroupCoordinatorNotAvailable,
    /// This is not the correct coordinator (`NOT_COORDINATOR`, 16).
    NotCoordinatorForGroup,
    /// Operation attempted on an invalid topic (`INVALID_TOPIC_EXCEPTION`, 17).
    InvalidTopic,
    /// Message batch larger than configured segment size (`RECORD_LIST_TOO_LARGE`, 18).
    RecordListTooLarge,
    /// Fewer in-sync replicas than required (`NOT_ENOUGH_REPLICAS`, 19).
    NotEnoughReplicas,
    /// Written to the log, but to fewer in-sync replicas than required (`NOT_ENOUGH_REPLICAS_AFTER_APPEND`, 20).
    NotEnoughReplicasAfterAppend,
    /// Invalid `required_acks` value (`INVALID_REQUIRED_ACKS`, 21).
    InvalidRequiredAcks,
    /// Specified group generation id is not valid (`ILLEGAL_GENERATION`, 22).
    IllegalGeneration,
    /// Group member's supported protocols are incompatible (`INCONSISTENT_GROUP_PROTOCOL`, 23).
    InconsistentGroupProtocol,
    /// The group id is invalid (`INVALID_GROUP_ID`, 24).
    InvalidGroupId,
    /// The coordinator is not aware of this member (`UNKNOWN_MEMBER_ID`, 25).
    UnknownMemberId,
    /// Session timeout is outside the allowed broker range (`INVALID_SESSION_TIMEOUT`, 26).
    InvalidSessionTimeout,
    /// The group is rebalancing, so a rejoin is needed (`REBALANCE_IN_PROGRESS`, 27).
    RebalanceInProgress,
    /// The committing offset data size is not valid (`INVALID_COMMIT_OFFSET_SIZE`, 28).
    InvalidCommitOffsetSize,
    /// Topic authorization failed (`TOPIC_AUTHORIZATION_FAILED`, 29).
    TopicAuthorizationFailed,
    /// Group authorization failed (`GROUP_AUTHORIZATION_FAILED`, 30).
    GroupAuthorizationFailed,
    /// Cluster authorization failed (`CLUSTER_AUTHORIZATION_FAILED`, 31).
    ClusterAuthorizationFailed,
    /// The timestamp of the message is out of acceptable range (`INVALID_TIMESTAMP`, 32).
    InvalidTimestamp,
    /// The broker does not support the requested SASL mechanism (`UNSUPPORTED_SASL_MECHANISM`, 33).
    UnsupportedSaslMechanism,
    /// Request is not valid given the current SASL state (`ILLEGAL_SASL_STATE`, 34).
    IllegalSaslState,
    /// The version of API is not supported (`UNSUPPORTED_VERSION`, 35).
    UnsupportedVersion,
    /// Topic with this name already exists (`TOPIC_ALREADY_EXISTS`, 36).
    TopicAlreadyExists,
    /// Number of partitions is below 1 (`INVALID_PARTITIONS`, 37).
    InvalidPartitions,
    /// Replication factor is invalid (`INVALID_REPLICATION_FACTOR`, 38).
    InvalidReplicationFactor,
    /// Replica assignment is invalid (`INVALID_REPLICA_ASSIGNMENT`, 39).
    InvalidReplicaAssignment,
    /// Configuration is invalid (`INVALID_CONFIG`, 40).
    InvalidConfig,
    /// This is not the correct controller for this cluster (`NOT_CONTROLLER`, 41).
    NotController,
    /// Request was malformed or sent to an incompatible broker (`INVALID_REQUEST`, 42).
    InvalidRequest,
    /// The message format version on the broker does not support the request (`UNSUPPORTED_FOR_MESSAGE_FORMAT`, 43).
    UnsupportedForMessageFormat,
    /// Request parameters do not satisfy the configured policy (`POLICY_VIOLATION`, 44).
    PolicyViolation,
    /// The broker received an out of order sequence number (`OUT_OF_ORDER_SEQUENCE_NUMBER`, 45).
    OutOfOrderSequenceNumber,
    /// The broker received a duplicate sequence number (`DUPLICATE_SEQUENCE_NUMBER`, 46).
    DuplicateSequenceNumber,
    /// Producer attempted to produce with an old epoch (`INVALID_PRODUCER_EPOCH`, 47).
    InvalidProducerEpoch,
    /// The producer attempted a transactional operation in an invalid state (`INVALID_TXN_STATE`, 48).
    InvalidTxnState,
    /// Producer id is not currently assigned to its transactional id (`INVALID_PRODUCER_ID_MAPPING`, 49).
    InvalidProducerIdMapping,
    /// Transaction timeout exceeds broker maximum (`INVALID_TRANSACTION_TIMEOUT`, 50).
    InvalidTransactionTimeout,
    /// Producer attempted to update a transaction while another concurrent operation was ongoing (`CONCURRENT_TRANSACTIONS`, 51).
    ConcurrentTransactions,
    /// Transaction coordinator sending WriteTxnMarker is no longer current (`TRANSACTION_COORDINATOR_FENCED`, 52).
    TransactionCoordinatorFenced,
    /// Transactional Id authorization failed (`TRANSACTIONAL_ID_AUTHORIZATION_FAILED`, 53).
    TransactionalIdAuthorizationFailed,
    /// Security features are disabled (`SECURITY_DISABLED`, 54).
    SecurityDisabled,
    /// The broker did not attempt to execute this operation (`OPERATION_NOT_ATTEMPTED`, 55).
    OperationNotAttempted,
    /// Disk error when accessing log file (`KAFKA_STORAGE_ERROR`, 56).
    KafkaStorageError,
    /// The user-specified log directory was not found (`LOG_DIR_NOT_FOUND`, 57).
    LogDirNotFound,
    /// SASL authentication failed (`SASL_AUTHENTICATION_FAILED`, 58).
    SaslAuthenticationFailed,
    /// Broker could not locate producer metadata for the producerId (`UNKNOWN_PRODUCER_ID`, 59).
    UnknownProducerId,
    /// A partition reassignment is in progress (`REASSIGNMENT_IN_PROGRESS`, 60).
    ReassignmentInProgress,
    /// Delegation Token feature is not enabled (`DELEGATION_TOKEN_AUTH_DISABLED`, 61).
    DelegationTokenAuthDisabled,
    /// Delegation Token is not found on server (`DELEGATION_TOKEN_NOT_FOUND`, 62).
    DelegationTokenNotFound,
    /// Specified Principal is not valid Owner/Renewer (`DELEGATION_TOKEN_OWNER_MISMATCH`, 63).
    DelegationTokenOwnerMismatch,
    /// Delegation Token requests are not allowed on this channel (`DELEGATION_TOKEN_REQUEST_NOT_ALLOWED`, 64).
    DelegationTokenRequestNotAllowed,
    /// Delegation Token authorization failed (`DELEGATION_TOKEN_AUTHORIZATION_FAILED`, 65).
    DelegationTokenAuthorizationFailed,
    /// Delegation Token is expired (`DELEGATION_TOKEN_EXPIRED`, 66).
    DelegationTokenExpired,
    /// Supplied principalType is not supported (`INVALID_PRINCIPAL_TYPE`, 67).
    InvalidPrincipalType,
    /// The group is not empty (`NON_EMPTY_GROUP`, 68).
    NonEmptyGroup,
    /// The group id does not exist (`GROUP_ID_NOT_FOUND`, 69).
    GroupIdNotFound,
    /// The fetch session ID was not found (`FETCH_SESSION_ID_NOT_FOUND`, 70).
    FetchSessionIdNotFound,
    /// The fetch session epoch is invalid (`INVALID_FETCH_SESSION_EPOCH`, 71).
    InvalidFetchSessionEpoch,
    /// No matching listener on the leader broker (`LISTENER_NOT_FOUND`, 72).
    ListenerNotFound,
    /// Topic deletion is disabled (`TOPIC_DELETION_DISABLED`, 73).
    TopicDeletionDisabled,
    /// The leader epoch in the request is older than the epoch on the broker (`FENCED_LEADER_EPOCH`, 74).
    FencedLeaderEpoch,
    /// The leader epoch in the request is newer than the epoch on the broker (`UNKNOWN_LEADER_EPOCH`, 75).
    UnknownLeaderEpoch,
    /// The requesting client does not support the compression type (`UNSUPPORTED_COMPRESSION_TYPE`, 76).
    UnsupportedCompressionType,
    /// Broker epoch has changed (`STALE_BROKER_EPOCH`, 77).
    StaleBrokerEpoch,
    /// The leader high watermark has not caught up from a recent leader election (`OFFSET_NOT_AVAILABLE`, 78).
    OffsetNotAvailable,
    /// The group member needs a valid member id before entering a consumer group (`MEMBER_ID_REQUIRED`, 79).
    MemberIdRequired,
    /// The preferred leader was not available (`PREFERRED_LEADER_NOT_AVAILABLE`, 80).
    PreferredLeaderNotAvailable,
    /// The group has reached its maximum size (`GROUP_MAX_SIZE_REACHED`, 81).
    GroupMaxSizeReached,
    /// Static consumer rejected because another consumer registered the same instance id (`FENCED_INSTANCE_ID`, 82).
    FencedInstanceId,
    /// Eligible topic partition leaders are not available (`ELIGIBLE_LEADERS_NOT_AVAILABLE`, 83).
    EligibleLeadersNotAvailable,
    /// Leader election not needed for topic partition (`ELECTION_NOT_NEEDED`, 84).
    ElectionNotNeeded,
    /// No partition reassignment is in progress (`NO_REASSIGNMENT_IN_PROGRESS`, 85).
    NoReassignmentInProgress,
    /// Deleting offsets is forbidden while the consumer group is actively subscribed (`GROUP_SUBSCRIBED_TO_TOPIC`, 86).
    GroupSubscribedToTopic,
    /// Record failed validation on broker (`INVALID_RECORD`, 87).
    InvalidRecord,
    /// There are unstable offsets that need to be cleared (`UNSTABLE_OFFSET_COMMIT`, 88).
    UnstableOffsetCommit,
    /// The throttling quota has been exceeded (`THROTTLING_QUOTA_EXCEEDED`, 89).
    ThrottlingQuotaExceeded,
    /// A newer producer with the same transactionalId fenced this one (`PRODUCER_FENCED`, 90).
    ProducerFenced,
    /// Request referred to a resource that does not exist (`RESOURCE_NOT_FOUND`, 91).
    ResourceNotFound,
    /// Request referred to the same resource twice (`DUPLICATE_RESOURCE`, 92).
    DuplicateResource,
    /// Requested credential does not meet acceptability criteria (`UNACCEPTABLE_CREDENTIAL`, 93).
    UnacceptableCredential,
    /// Sender or recipient of voter-only request is not in expected voters (`INCONSISTENT_VOTER_SET`, 94).
    InconsistentVoterSet,
    /// The given update version was invalid (`INVALID_UPDATE_VERSION`, 95).
    InvalidUpdateVersion,
    /// Unable to update finalized features (`FEATURE_UPDATE_FAILED`, 96).
    FeatureUpdateFailed,
    /// Request principal deserialization failed during forwarding (`PRINCIPAL_DESERIALIZATION_FAILURE`, 97).
    PrincipalDeserializationFailure,
    /// Requested snapshot was not found (`SNAPSHOT_NOT_FOUND`, 98).
    SnapshotNotFound,
    /// Requested position is outside snapshot bounds (`POSITION_OUT_OF_RANGE`, 99).
    PositionOutOfRange,
    /// This server does not host this topic ID (`UNKNOWN_TOPIC_ID`, 100).
    UnknownTopicId,
    /// This broker ID is already in use (`DUPLICATE_BROKER_REGISTRATION`, 101).
    DuplicateBrokerRegistration,
    /// The given broker ID was not registered (`BROKER_ID_NOT_REGISTERED`, 102).
    BrokerIdNotRegistered,
    /// The log's topic ID did not match the topic ID in the request (`INCONSISTENT_TOPIC_ID`, 103).
    InconsistentTopicId,
    /// The clusterId in the request does not match the server (`INCONSISTENT_CLUSTER_ID`, 104).
    InconsistentClusterId,
    /// The transactionalId could not be found (`TRANSACTIONAL_ID_NOT_FOUND`, 105).
    TransactionalIdNotFound,
    /// The fetch session encountered inconsistent topic ID usage (`FETCH_SESSION_TOPIC_ID_ERROR`, 106).
    FetchSessionTopicIdError,
    /// The new ISR contains at least one ineligible replica (`INELIGIBLE_REPLICA`, 107).
    IneligibleReplica,
    /// AlterPartition succeeded but the leader has changed (`NEW_LEADER_ELECTED`, 108).
    NewLeaderElected,
    /// The requested offset is moved to tiered storage (`OFFSET_MOVED_TO_TIERED_STORAGE`, 109).
    OffsetMovedToTieredStorage,
    /// Member epoch is fenced by the group coordinator (`FENCED_MEMBER_EPOCH`, 110).
    FencedMemberEpoch,
    /// Instance ID is still used by another member (`UNRELEASED_INSTANCE_ID`, 111).
    UnreleasedInstanceId,
    /// The assignor or its version range is not supported (`UNSUPPORTED_ASSIGNOR`, 112).
    UnsupportedAssignor,
    /// Member epoch is stale (`STALE_MEMBER_EPOCH`, 113).
    StaleMemberEpoch,
    /// Request sent to an endpoint of the wrong type (`MISMATCHED_ENDPOINT_TYPE`, 114).
    MismatchedEndpointType,
    /// This endpoint type is not supported yet (`UNSUPPORTED_ENDPOINT_TYPE`, 115).
    UnsupportedEndpointType,
    /// This controller ID is not known (`UNKNOWN_CONTROLLER_ID`, 116).
    UnknownControllerId,
    /// Push telemetry request has an invalid or outdated subscription ID (`UNKNOWN_SUBSCRIPTION_ID`, 117).
    UnknownSubscriptionId,
    /// Push telemetry request exceeds broker maximum size (`TELEMETRY_TOO_LARGE`, 118).
    TelemetryTooLarge,
    /// The controller considered the broker registration invalid (`INVALID_REGISTRATION`, 119).
    InvalidRegistration,
    /// Server encountered an error with the transaction; client can abort to continue (`TRANSACTION_ABORTABLE`, 120).
    TransactionAbortable,
    /// The record state is invalid (`INVALID_RECORD_STATE`, 121).
    InvalidRecordState,
    /// The share session was not found (`SHARE_SESSION_NOT_FOUND`, 122).
    ShareSessionNotFound,
    /// The share session epoch is invalid (`INVALID_SHARE_SESSION_EPOCH`, 123).
    InvalidShareSessionEpoch,
    /// Coordinator rejected request because state epoch did not match (`FENCED_STATE_EPOCH`, 124).
    FencedStateEpoch,
    /// The voter key does not match the receiving replica's key (`INVALID_VOTER_KEY`, 125).
    InvalidVoterKey,
    /// The voter is already part of the set of voters (`DUPLICATE_VOTER`, 126).
    DuplicateVoter,
    /// The voter is not part of the set of voters (`VOTER_NOT_FOUND`, 127).
    VoterNotFound,
    /// The regular expression is not valid (`INVALID_REGULAR_EXPRESSION`, 128).
    InvalidRegularExpression,
    /// Client metadata is stale; client should rebootstrap (`REBOOTSTRAP_REQUIRED`, 129).
    RebootstrapRequired,
    /// The supplied topology is invalid (`STREAMS_INVALID_TOPOLOGY`, 130).
    StreamsInvalidTopology,
    /// The supplied topology epoch is invalid (`STREAMS_INVALID_TOPOLOGY_EPOCH`, 131).
    StreamsInvalidTopologyEpoch,
    /// The supplied topology epoch is outdated (`STREAMS_TOPOLOGY_FENCED`, 132).
    StreamsTopologyFenced,
    /// The limit of share sessions has been reached (`SHARE_SESSION_LIMIT_REACHED`, 133).
    ShareSessionLimitReached,
    /// DeleteGroups could not complete (`GROUP_DELETION_FAILED`, 134).
    GroupDeletionFailed,
    /// Broker could not process topology description update (`STREAMS_TOPOLOGY_DESCRIPTION_UPDATE_FAILED`, 135).
    StreamsTopologyDescriptionUpdateFailed,
    /// The given controller ID was not registered (`CONTROLLER_ID_NOT_REGISTERED`, 136).
    ControllerIdNotRegistered,
    /// An unrecognized non-zero Kafka error code.
    Other(i16),
}

impl KafkaCode {
    /// Converts a raw Kafka wire error code to `Option<KafkaCode>`, returning `None` for `0` (no error).
    #[must_use]
    pub const fn from_code(n: i16) -> Option<Self> {
        match n {
            0 => None,
            -1 => Some(Self::Unknown),
            1 => Some(Self::OffsetOutOfRange),
            2 => Some(Self::CorruptMessage),
            3 => Some(Self::UnknownTopicOrPartition),
            4 => Some(Self::InvalidMessageSize),
            5 => Some(Self::LeaderNotAvailable),
            6 => Some(Self::NotLeaderForPartition),
            7 => Some(Self::RequestTimedOut),
            8 => Some(Self::BrokerNotAvailable),
            9 => Some(Self::ReplicaNotAvailable),
            10 => Some(Self::MessageSizeTooLarge),
            11 => Some(Self::StaleControllerEpoch),
            12 => Some(Self::OffsetMetadataTooLarge),
            13 => Some(Self::NetworkException),
            14 => Some(Self::GroupLoadInProgress),
            15 => Some(Self::GroupCoordinatorNotAvailable),
            16 => Some(Self::NotCoordinatorForGroup),
            17 => Some(Self::InvalidTopic),
            18 => Some(Self::RecordListTooLarge),
            19 => Some(Self::NotEnoughReplicas),
            20 => Some(Self::NotEnoughReplicasAfterAppend),
            21 => Some(Self::InvalidRequiredAcks),
            22 => Some(Self::IllegalGeneration),
            23 => Some(Self::InconsistentGroupProtocol),
            24 => Some(Self::InvalidGroupId),
            25 => Some(Self::UnknownMemberId),
            26 => Some(Self::InvalidSessionTimeout),
            27 => Some(Self::RebalanceInProgress),
            28 => Some(Self::InvalidCommitOffsetSize),
            29 => Some(Self::TopicAuthorizationFailed),
            30 => Some(Self::GroupAuthorizationFailed),
            31 => Some(Self::ClusterAuthorizationFailed),
            32 => Some(Self::InvalidTimestamp),
            33 => Some(Self::UnsupportedSaslMechanism),
            34 => Some(Self::IllegalSaslState),
            35 => Some(Self::UnsupportedVersion),
            36 => Some(Self::TopicAlreadyExists),
            37 => Some(Self::InvalidPartitions),
            38 => Some(Self::InvalidReplicationFactor),
            39 => Some(Self::InvalidReplicaAssignment),
            40 => Some(Self::InvalidConfig),
            41 => Some(Self::NotController),
            42 => Some(Self::InvalidRequest),
            43 => Some(Self::UnsupportedForMessageFormat),
            44 => Some(Self::PolicyViolation),
            45 => Some(Self::OutOfOrderSequenceNumber),
            46 => Some(Self::DuplicateSequenceNumber),
            47 => Some(Self::InvalidProducerEpoch),
            48 => Some(Self::InvalidTxnState),
            49 => Some(Self::InvalidProducerIdMapping),
            50 => Some(Self::InvalidTransactionTimeout),
            51 => Some(Self::ConcurrentTransactions),
            52 => Some(Self::TransactionCoordinatorFenced),
            53 => Some(Self::TransactionalIdAuthorizationFailed),
            54 => Some(Self::SecurityDisabled),
            55 => Some(Self::OperationNotAttempted),
            56 => Some(Self::KafkaStorageError),
            57 => Some(Self::LogDirNotFound),
            58 => Some(Self::SaslAuthenticationFailed),
            59 => Some(Self::UnknownProducerId),
            60 => Some(Self::ReassignmentInProgress),
            61 => Some(Self::DelegationTokenAuthDisabled),
            62 => Some(Self::DelegationTokenNotFound),
            63 => Some(Self::DelegationTokenOwnerMismatch),
            64 => Some(Self::DelegationTokenRequestNotAllowed),
            65 => Some(Self::DelegationTokenAuthorizationFailed),
            66 => Some(Self::DelegationTokenExpired),
            67 => Some(Self::InvalidPrincipalType),
            68 => Some(Self::NonEmptyGroup),
            69 => Some(Self::GroupIdNotFound),
            70 => Some(Self::FetchSessionIdNotFound),
            71 => Some(Self::InvalidFetchSessionEpoch),
            72 => Some(Self::ListenerNotFound),
            73 => Some(Self::TopicDeletionDisabled),
            74 => Some(Self::FencedLeaderEpoch),
            75 => Some(Self::UnknownLeaderEpoch),
            76 => Some(Self::UnsupportedCompressionType),
            77 => Some(Self::StaleBrokerEpoch),
            78 => Some(Self::OffsetNotAvailable),
            79 => Some(Self::MemberIdRequired),
            80 => Some(Self::PreferredLeaderNotAvailable),
            81 => Some(Self::GroupMaxSizeReached),
            82 => Some(Self::FencedInstanceId),
            83 => Some(Self::EligibleLeadersNotAvailable),
            84 => Some(Self::ElectionNotNeeded),
            85 => Some(Self::NoReassignmentInProgress),
            86 => Some(Self::GroupSubscribedToTopic),
            87 => Some(Self::InvalidRecord),
            88 => Some(Self::UnstableOffsetCommit),
            89 => Some(Self::ThrottlingQuotaExceeded),
            90 => Some(Self::ProducerFenced),
            91 => Some(Self::ResourceNotFound),
            92 => Some(Self::DuplicateResource),
            93 => Some(Self::UnacceptableCredential),
            94 => Some(Self::InconsistentVoterSet),
            95 => Some(Self::InvalidUpdateVersion),
            96 => Some(Self::FeatureUpdateFailed),
            97 => Some(Self::PrincipalDeserializationFailure),
            98 => Some(Self::SnapshotNotFound),
            99 => Some(Self::PositionOutOfRange),
            100 => Some(Self::UnknownTopicId),
            101 => Some(Self::DuplicateBrokerRegistration),
            102 => Some(Self::BrokerIdNotRegistered),
            103 => Some(Self::InconsistentTopicId),
            104 => Some(Self::InconsistentClusterId),
            105 => Some(Self::TransactionalIdNotFound),
            106 => Some(Self::FetchSessionTopicIdError),
            107 => Some(Self::IneligibleReplica),
            108 => Some(Self::NewLeaderElected),
            109 => Some(Self::OffsetMovedToTieredStorage),
            110 => Some(Self::FencedMemberEpoch),
            111 => Some(Self::UnreleasedInstanceId),
            112 => Some(Self::UnsupportedAssignor),
            113 => Some(Self::StaleMemberEpoch),
            114 => Some(Self::MismatchedEndpointType),
            115 => Some(Self::UnsupportedEndpointType),
            116 => Some(Self::UnknownControllerId),
            117 => Some(Self::UnknownSubscriptionId),
            118 => Some(Self::TelemetryTooLarge),
            119 => Some(Self::InvalidRegistration),
            120 => Some(Self::TransactionAbortable),
            121 => Some(Self::InvalidRecordState),
            122 => Some(Self::ShareSessionNotFound),
            123 => Some(Self::InvalidShareSessionEpoch),
            124 => Some(Self::FencedStateEpoch),
            125 => Some(Self::InvalidVoterKey),
            126 => Some(Self::DuplicateVoter),
            127 => Some(Self::VoterNotFound),
            128 => Some(Self::InvalidRegularExpression),
            129 => Some(Self::RebootstrapRequired),
            130 => Some(Self::StreamsInvalidTopology),
            131 => Some(Self::StreamsInvalidTopologyEpoch),
            132 => Some(Self::StreamsTopologyFenced),
            133 => Some(Self::ShareSessionLimitReached),
            134 => Some(Self::GroupDeletionFailed),
            135 => Some(Self::StreamsTopologyDescriptionUpdateFailed),
            136 => Some(Self::ControllerIdNotRegistered),
            other => Some(Self::Other(other)),
        }
    }

    /// Returns the numeric Kafka wire protocol error code.
    #[must_use]
    pub const fn code(self) -> i16 {
        match self {
            Self::Unknown => -1,
            Self::OffsetOutOfRange => 1,
            Self::CorruptMessage => 2,
            Self::UnknownTopicOrPartition => 3,
            Self::InvalidMessageSize => 4,
            Self::LeaderNotAvailable => 5,
            Self::NotLeaderForPartition => 6,
            Self::RequestTimedOut => 7,
            Self::BrokerNotAvailable => 8,
            Self::ReplicaNotAvailable => 9,
            Self::MessageSizeTooLarge => 10,
            Self::StaleControllerEpoch => 11,
            Self::OffsetMetadataTooLarge => 12,
            Self::NetworkException => 13,
            Self::GroupLoadInProgress => 14,
            Self::GroupCoordinatorNotAvailable => 15,
            Self::NotCoordinatorForGroup => 16,
            Self::InvalidTopic => 17,
            Self::RecordListTooLarge => 18,
            Self::NotEnoughReplicas => 19,
            Self::NotEnoughReplicasAfterAppend => 20,
            Self::InvalidRequiredAcks => 21,
            Self::IllegalGeneration => 22,
            Self::InconsistentGroupProtocol => 23,
            Self::InvalidGroupId => 24,
            Self::UnknownMemberId => 25,
            Self::InvalidSessionTimeout => 26,
            Self::RebalanceInProgress => 27,
            Self::InvalidCommitOffsetSize => 28,
            Self::TopicAuthorizationFailed => 29,
            Self::GroupAuthorizationFailed => 30,
            Self::ClusterAuthorizationFailed => 31,
            Self::InvalidTimestamp => 32,
            Self::UnsupportedSaslMechanism => 33,
            Self::IllegalSaslState => 34,
            Self::UnsupportedVersion => 35,
            Self::TopicAlreadyExists => 36,
            Self::InvalidPartitions => 37,
            Self::InvalidReplicationFactor => 38,
            Self::InvalidReplicaAssignment => 39,
            Self::InvalidConfig => 40,
            Self::NotController => 41,
            Self::InvalidRequest => 42,
            Self::UnsupportedForMessageFormat => 43,
            Self::PolicyViolation => 44,
            Self::OutOfOrderSequenceNumber => 45,
            Self::DuplicateSequenceNumber => 46,
            Self::InvalidProducerEpoch => 47,
            Self::InvalidTxnState => 48,
            Self::InvalidProducerIdMapping => 49,
            Self::InvalidTransactionTimeout => 50,
            Self::ConcurrentTransactions => 51,
            Self::TransactionCoordinatorFenced => 52,
            Self::TransactionalIdAuthorizationFailed => 53,
            Self::SecurityDisabled => 54,
            Self::OperationNotAttempted => 55,
            Self::KafkaStorageError => 56,
            Self::LogDirNotFound => 57,
            Self::SaslAuthenticationFailed => 58,
            Self::UnknownProducerId => 59,
            Self::ReassignmentInProgress => 60,
            Self::DelegationTokenAuthDisabled => 61,
            Self::DelegationTokenNotFound => 62,
            Self::DelegationTokenOwnerMismatch => 63,
            Self::DelegationTokenRequestNotAllowed => 64,
            Self::DelegationTokenAuthorizationFailed => 65,
            Self::DelegationTokenExpired => 66,
            Self::InvalidPrincipalType => 67,
            Self::NonEmptyGroup => 68,
            Self::GroupIdNotFound => 69,
            Self::FetchSessionIdNotFound => 70,
            Self::InvalidFetchSessionEpoch => 71,
            Self::ListenerNotFound => 72,
            Self::TopicDeletionDisabled => 73,
            Self::FencedLeaderEpoch => 74,
            Self::UnknownLeaderEpoch => 75,
            Self::UnsupportedCompressionType => 76,
            Self::StaleBrokerEpoch => 77,
            Self::OffsetNotAvailable => 78,
            Self::MemberIdRequired => 79,
            Self::PreferredLeaderNotAvailable => 80,
            Self::GroupMaxSizeReached => 81,
            Self::FencedInstanceId => 82,
            Self::EligibleLeadersNotAvailable => 83,
            Self::ElectionNotNeeded => 84,
            Self::NoReassignmentInProgress => 85,
            Self::GroupSubscribedToTopic => 86,
            Self::InvalidRecord => 87,
            Self::UnstableOffsetCommit => 88,
            Self::ThrottlingQuotaExceeded => 89,
            Self::ProducerFenced => 90,
            Self::ResourceNotFound => 91,
            Self::DuplicateResource => 92,
            Self::UnacceptableCredential => 93,
            Self::InconsistentVoterSet => 94,
            Self::InvalidUpdateVersion => 95,
            Self::FeatureUpdateFailed => 96,
            Self::PrincipalDeserializationFailure => 97,
            Self::SnapshotNotFound => 98,
            Self::PositionOutOfRange => 99,
            Self::UnknownTopicId => 100,
            Self::DuplicateBrokerRegistration => 101,
            Self::BrokerIdNotRegistered => 102,
            Self::InconsistentTopicId => 103,
            Self::InconsistentClusterId => 104,
            Self::TransactionalIdNotFound => 105,
            Self::FetchSessionTopicIdError => 106,
            Self::IneligibleReplica => 107,
            Self::NewLeaderElected => 108,
            Self::OffsetMovedToTieredStorage => 109,
            Self::FencedMemberEpoch => 110,
            Self::UnreleasedInstanceId => 111,
            Self::UnsupportedAssignor => 112,
            Self::StaleMemberEpoch => 113,
            Self::MismatchedEndpointType => 114,
            Self::UnsupportedEndpointType => 115,
            Self::UnknownControllerId => 116,
            Self::UnknownSubscriptionId => 117,
            Self::TelemetryTooLarge => 118,
            Self::InvalidRegistration => 119,
            Self::TransactionAbortable => 120,
            Self::InvalidRecordState => 121,
            Self::ShareSessionNotFound => 122,
            Self::InvalidShareSessionEpoch => 123,
            Self::FencedStateEpoch => 124,
            Self::InvalidVoterKey => 125,
            Self::DuplicateVoter => 126,
            Self::VoterNotFound => 127,
            Self::InvalidRegularExpression => 128,
            Self::RebootstrapRequired => 129,
            Self::StreamsInvalidTopology => 130,
            Self::StreamsInvalidTopologyEpoch => 131,
            Self::StreamsTopologyFenced => 132,
            Self::ShareSessionLimitReached => 133,
            Self::GroupDeletionFailed => 134,
            Self::StreamsTopologyDescriptionUpdateFailed => 135,
            Self::ControllerIdNotRegistered => 136,
            Self::Other(code) => code,
        }
    }

    /// Returns `true` if Apache Kafka classifies this error as retriable (`RetriableException`).
    #[must_use]
    pub const fn is_retriable(self) -> bool {
        matches!(
            self,
            Self::CorruptMessage
                | Self::UnknownTopicOrPartition
                | Self::LeaderNotAvailable
                | Self::NotLeaderForPartition
                | Self::RequestTimedOut
                | Self::ReplicaNotAvailable
                | Self::NetworkException
                | Self::GroupLoadInProgress
                | Self::GroupCoordinatorNotAvailable
                | Self::NotCoordinatorForGroup
                | Self::NotEnoughReplicas
                | Self::NotEnoughReplicasAfterAppend
                | Self::NotController
                | Self::ConcurrentTransactions
                | Self::KafkaStorageError
                | Self::FetchSessionIdNotFound
                | Self::InvalidFetchSessionEpoch
                | Self::ListenerNotFound
                | Self::FencedLeaderEpoch
                | Self::UnknownLeaderEpoch
                | Self::OffsetNotAvailable
                | Self::PreferredLeaderNotAvailable
                | Self::EligibleLeadersNotAvailable
                | Self::ElectionNotNeeded
                | Self::UnstableOffsetCommit
                | Self::ThrottlingQuotaExceeded
                | Self::UnknownTopicId
                | Self::InconsistentTopicId
                | Self::FetchSessionTopicIdError
                | Self::ShareSessionNotFound
                | Self::InvalidShareSessionEpoch
                | Self::ShareSessionLimitReached
        )
    }

    /// Returns `true` if Apache Kafka classifies this error as indicating stale client metadata
    /// (`InvalidMetadataException`).
    #[must_use]
    pub const fn invalidates_metadata(self) -> bool {
        matches!(
            self,
            Self::UnknownTopicOrPartition
                | Self::LeaderNotAvailable
                | Self::NotLeaderForPartition
                | Self::ReplicaNotAvailable
                | Self::NetworkException
                | Self::KafkaStorageError
                | Self::ListenerNotFound
                | Self::FencedLeaderEpoch
                | Self::PreferredLeaderNotAvailable
                | Self::EligibleLeadersNotAvailable
                | Self::ElectionNotNeeded
                | Self::UnknownTopicId
                | Self::InconsistentTopicId
        )
    }
}

#[cfg(test)]
mod tests {
    use super::KafkaCode;

    #[test]
    fn kafka_code_round_trips_all_known_codes() {
        assert_eq!(KafkaCode::from_code(0), None);
        assert_eq!(KafkaCode::from_code(-1), Some(KafkaCode::Unknown));
        assert_eq!(KafkaCode::Unknown.code(), -1);

        for raw in 1..=136i16 {
            let parsed = KafkaCode::from_code(raw).expect("known non-zero code");
            assert!(
                !matches!(parsed, KafkaCode::Other(_)),
                "code {raw} should map to a named KafkaCode variant"
            );
            assert_eq!(parsed.code(), raw);
        }
    }

    #[test]
    fn kafka_code_maps_unrecognized_values_to_other() {
        for raw in [i16::MIN, -100, -2, 137, 999, i16::MAX] {
            let parsed = KafkaCode::from_code(raw).unwrap();
            assert_eq!(parsed, KafkaCode::Other(raw));
            assert_eq!(parsed.code(), raw);
            assert!(!parsed.is_retriable());
            assert!(!parsed.invalidates_metadata());
        }
    }

    #[test]
    fn kafka_code_metadata_invalidation_implies_retriable() {
        let mut invalidated_count = 0usize;
        let mut retriable_count = 0usize;
        for raw in -1..=136i16 {
            if let Some(code) = KafkaCode::from_code(raw) {
                if code.is_retriable() {
                    retriable_count += 1;
                }
                if code.invalidates_metadata() {
                    invalidated_count += 1;
                    assert!(
                        code.is_retriable(),
                        "{code:?} invalidates metadata and should also be retriable"
                    );
                }
            }
        }
        assert!(invalidated_count > 0);
        assert!(retriable_count > invalidated_count);

        for code in [
            KafkaCode::UnknownTopicOrPartition,
            KafkaCode::LeaderNotAvailable,
            KafkaCode::NotLeaderForPartition,
            KafkaCode::UnknownTopicId,
            KafkaCode::InconsistentTopicId,
        ] {
            assert!(
                code.invalidates_metadata(),
                "{code:?} must invalidate metadata"
            );
            assert!(code.is_retriable(), "{code:?} must be retriable");
        }
        assert!(KafkaCode::RequestTimedOut.is_retriable());
        assert!(!KafkaCode::RequestTimedOut.invalidates_metadata());
        assert!(!KafkaCode::InvalidTimestamp.is_retriable());
        assert!(!KafkaCode::InvalidTimestamp.invalidates_metadata());
    }
}
