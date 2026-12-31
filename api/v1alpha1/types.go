package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Condition types. True is always good.
const (
	Ready = "Ready"
	// MemorySufficient belongs to a NeonInstance and to the databases in it.
	MemorySufficient = "MemorySufficient"
	// Available, DataIntact, UsersReady, LastBackupSucceeded and ContinuousArchiving belong to a NeonDatabase.
	Available           = "Available"
	DataIntact          = "DataIntact"
	UsersReady          = "UsersReady"
	LastBackupSucceeded = "LastBackupSucceeded"
	ContinuousArchiving = "ContinuousArchiving"
	// ObjectStorageReachable belongs to a NeonCluster.
	ObjectStorageReachable = "ObjectStorageReachable"
)

// Phase sums up the status for people. Everything else reads conditions.
// +kubebuilder:validation:Enum=Deleting;RecoveryRequired;Blocked;Failing;Waiting;Progressing;Degraded;Ready
type Phase string

const (
	PhaseDeleting         Phase = "Deleting"
	PhaseRecoveryRequired Phase = "RecoveryRequired"
	PhaseBlocked          Phase = "Blocked"
	PhaseFailing          Phase = "Failing"
	PhaseWaiting          Phase = "Waiting"
	PhaseProgressing      Phase = "Progressing"
	PhaseDegraded         Phase = "Degraded"
	PhaseReady            Phase = "Ready"
)

// CredentialsEndpoint issues short-lived S3 credentials for a Kubernetes identity.
// It speaks the protocol of AWS container credentials.
type CredentialsEndpoint struct {
	// URL is loaded as it is. It names the bucket and prefix if the endpoint needs them.
	// +kubebuilder:validation:Pattern=`^https://[^?#\s]+$`
	URL string `json:"url"`
	// Audience of the tokens for the ServiceAccount <cluster>-storage, which NeonOps creates.
	// +kubebuilder:validation:MinLength=1
	Audience string `json:"audience"`
}

// S3Location is an S3-compatible bucket with an exclusive prefix.
// +kubebuilder:validation:XValidation:rule="has(self.credentialsSecretRef) != has(self.credentialsEndpoint)",message="set either credentialsSecretRef or credentialsEndpoint"
type S3Location struct {
	// +kubebuilder:validation:Pattern=`^https?://[A-Za-z0-9.:-]+$`
	Endpoint string `json:"endpoint"`
	// +kubebuilder:validation:Pattern=`^[a-z0-9-]+$`
	// +kubebuilder:default=auto
	Region string `json:"region,omitempty"`
	// +kubebuilder:validation:Pattern=`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`
	Bucket string `json:"bucket"`
	// Prefix ends with a slash.
	// +kubebuilder:validation:Pattern=`^([a-z0-9][a-z0-9_-]*/)+$`
	// +kubebuilder:validation:MaxLength=200
	Prefix string `json:"prefix"`
	// CredentialsSecretRef names a Secret with accessKeyID and secretAccessKey.
	// +kubebuilder:validation:MinLength=1
	CredentialsSecretRef string `json:"credentialsSecretRef,omitempty"`
	// CredentialsEndpoint replaces the Secret with credentials that expire.
	CredentialsEndpoint *CredentialsEndpoint `json:"credentialsEndpoint,omitempty"`
}

type Volume struct {
	Size             resource.Quantity `json:"size"`
	StorageClassName *string           `json:"storageClassName,omitempty"`
}

type Volumes struct {
	// Pageserver is a cache. It may be smaller than the databases.
	// +kubebuilder:validation:XValidation:rule="quantity(string(self.size)).compareTo(quantity('1Gi')) >= 0",message="pageserver volume must be at least 1Gi"
	Pageserver Volume `json:"pageserver"`
	Safekeeper Volume `json:"safekeeper"`
}

type BootstrapMode string

const (
	BootstrapCreate  BootstrapMode = "Create"
	BootstrapRecover BootstrapMode = "Recover"
)

// +kubebuilder:validation:XValidation:rule="self.mode != 'Recover' || (has(self.expectedEpoch) && has(self.previousOwnerFenced) && self.previousOwnerFenced)",message="Recover requires expectedEpoch and previousOwnerFenced: true"
type Bootstrap struct {
	// +kubebuilder:validation:Enum=Create;Recover
	Mode BootstrapMode `json:"mode"`
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`
	RequestID string `json:"requestID"`
	// ExpectedEpoch is the epoch recorded by the installation being replaced.
	ExpectedEpoch int64 `json:"expectedEpoch,omitempty"`
	// PreviousOwnerFenced asserts that the old installation can no longer write.
	PreviousOwnerFenced bool `json:"previousOwnerFenced,omitempty"`
}

// InstanceMemory is what one PostgreSQL Pod gets.
// +kubebuilder:validation:XValidation:rule="!has(self.request) || !has(self.limit) || quantity(string(self.request)).compareTo(quantity(string(self.limit))) <= 0",message="request must not exceed limit"
type InstanceMemory struct {
	// +kubebuilder:default="128Mi"
	Request resource.Quantity `json:"request,omitempty"`
	// Limit also sets shared_buffers, to a quarter of it but at least 128MB.
	// +kubebuilder:default="512Mi"
	Limit resource.Quantity `json:"limit,omitempty"`
}

// SharedInstances configures the instances that NeonOps creates for databases that ask for nothing but a version.
type SharedInstances struct {
	// +kubebuilder:default={}
	Memory InstanceMemory `json:"memory,omitempty"`
	// ConnectionLimit applies to every database in an instance that is not its own.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=20
	ConnectionLimit int32 `json:"connectionLimit,omitempty"`
}

// +kubebuilder:validation:XValidation:rule="self.clusterID == oldSelf.clusterID",message="clusterID is immutable"
// +kubebuilder:validation:XValidation:rule="self.storage.endpoint == oldSelf.storage.endpoint && self.storage.bucket == oldSelf.storage.bucket && self.storage.region == oldSelf.storage.region && self.storage.prefix == oldSelf.storage.prefix",message="storage location is immutable"
type NeonClusterSpec struct {
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`
	ClusterID string     `json:"clusterID"`
	Storage   S3Location `json:"storage"`
	Volumes   Volumes    `json:"volumes"`
	Bootstrap Bootstrap  `json:"bootstrap"`
	// +kubebuilder:default={}
	SharedInstances SharedInstances `json:"sharedInstances,omitempty"`
}

// Component is one storage process.
type Component struct {
	Name    string `json:"name"`
	Ready   bool   `json:"ready"`
	Message string `json:"message,omitempty"`
}

type NeonClusterStatus struct {
	Phase Phase `json:"phase,omitempty"`
	// Message explains the phase. It is empty while everything is in order.
	Message            string `json:"message,omitempty"`
	ObservedGeneration int64  `json:"observedGeneration,omitempty"`
	// Epoch is the ownership epoch recorded in the remote registry.
	Epoch           int64  `json:"epoch,omitempty"`
	ActiveRequestID string `json:"activeRequestID,omitempty"`
	// +listType=map
	// +listMapKey=name
	Components []Component `json:"components,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Status",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Epoch",type=integer,JSONPath=`.status.epoch`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:printcolumn:name="Message",type=string,JSONPath=`.status.message`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.size() <= 40 && self.metadata.name.matches('^[a-z]([a-z0-9-]*[a-z0-9])?$')",message="name must be a DNS label of at most 40 characters"
type NeonCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              NeonClusterSpec   `json:"spec"`
	Status            NeonClusterStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type NeonClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NeonCluster `json:"items"`
}

type Provisioning string

const (
	ProvisioningAuto   Provisioning = "Auto"
	ProvisioningManual Provisioning = "Manual"
)

// +kubebuilder:validation:XValidation:rule="self.clusterRef == oldSelf.clusterRef && self.postgresVersion == oldSelf.postgresVersion",message="clusterRef and postgresVersion are immutable"
type NeonInstanceSpec struct {
	// +kubebuilder:validation:MinLength=1
	ClusterRef string `json:"clusterRef"`
	// PostgresVersion is the major version. A database moves to another instance for an upgrade.
	// +kubebuilder:validation:Enum=18;19
	PostgresVersion int `json:"postgresVersion"`
	// Provisioning says who owns this object. NeonOps creates Auto instances, sets their memory and removes them
	// after their last database. Set Manual to take one over: NeonOps then never changes the spec or removes it.
	// +kubebuilder:validation:Enum=Auto;Manual
	// +kubebuilder:default=Manual
	Provisioning Provisioning `json:"provisioning,omitempty"`
	// +kubebuilder:default={}
	Memory InstanceMemory `json:"memory,omitempty"`
}

type NeonInstanceStatus struct {
	Phase Phase `json:"phase,omitempty"`
	// Message explains the phase. It is empty while everything is in order.
	Message            string `json:"message,omitempty"`
	ObservedGeneration int64  `json:"observedGeneration,omitempty"`
	TenantID           string `json:"tenantID,omitempty"`
	TimelineID         string `json:"timelineID,omitempty"`
	// Databases are the databaseIDs with a NeonDatabase in this instance.
	Databases []string `json:"databases,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// NeonInstance is one PostgreSQL server with one timeline. It holds one or more databases.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Cluster",type=string,JSONPath=`.spec.clusterRef`
// +kubebuilder:printcolumn:name="PostgreSQL",type=integer,JSONPath=`.spec.postgresVersion`
// +kubebuilder:printcolumn:name="Provisioning",type=string,JSONPath=`.spec.provisioning`
// +kubebuilder:printcolumn:name="Memory",type=string,JSONPath=`.spec.memory.limit`
// +kubebuilder:printcolumn:name="Status",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Databases",type=string,JSONPath=`.status.databases`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:printcolumn:name="Message",type=string,JSONPath=`.status.message`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.size() <= 52 && self.metadata.name.matches('^[a-z]([a-z0-9-]*[a-z0-9])?$')",message="name must be a DNS label of at most 52 characters"
type NeonInstance struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              NeonInstanceSpec   `json:"spec"`
	Status            NeonInstanceStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type NeonInstanceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NeonInstance `json:"items"`
}

// Backup schedules logical dumps. Use a location outside the cluster prefix.
type Backup struct {
	// Schedule is a cron expression in UTC.
	// +kubebuilder:validation:MinLength=9
	Schedule string     `json:"schedule"`
	Storage  S3Location `json:"storage"`
}

// Source is what a new database starts with. The original is never changed.
type Source struct {
	// DatabaseID of the original in the same cluster. Its NeonDatabase may be deleted.
	// With dumps it only names the directory and may be unknown to the cluster.
	// +kubebuilder:validation:Pattern=`^[a-z]([a-z0-9-]{0,61}[a-z0-9])?$`
	DatabaseID string `json:"databaseID"`
	// Time selects a past state. Without it the latest state is used.
	Time *metav1.Time `json:"time,omitempty"`
	// Dumps is the backup.storage of the original. It imports the newest dump, up to time if set, instead of branching.
	Dumps *S3Location `json:"dumps,omitempty"`
}

type Access string

const (
	AccessReadOnly  Access = "ReadOnly"
	AccessReadWrite Access = "ReadWrite"
)

// User is an additional login that only works with data.
type User struct {
	// Name is the PostgreSQL role. It must be unique in the instance.
	// +kubebuilder:validation:Pattern=`^[a-z]([a-z0-9-]*[a-z0-9])?$`
	// +kubebuilder:validation:MaxLength=40
	// +kubebuilder:validation:XValidation:rule="!(self in ['postgres','public','none'])",message="reserved user name"
	Name string `json:"name"`
	// +kubebuilder:validation:Enum=ReadOnly;ReadWrite
	Access Access `json:"access"`
	// PasswordSecretRef names a Secret with password.
	// +kubebuilder:validation:MinLength=1
	PasswordSecretRef string `json:"passwordSecretRef"`
}

type DeletionPolicy string

const (
	DeletionRetain DeletionPolicy = "Retain"
	DeletionDelete DeletionPolicy = "Delete"
)

// +kubebuilder:validation:XValidation:rule="has(self.source) == has(oldSelf.source) && (!has(self.source) || self.source == oldSelf.source)",message="source is immutable"
// +kubebuilder:validation:XValidation:rule="!has(self.source) || has(self.source.dumps) || self.source.databaseID != self.databaseID",message="a database cannot be a branch of itself"
// +kubebuilder:validation:XValidation:rule="self.clusterRef == oldSelf.clusterRef && self.databaseID == oldSelf.databaseID",message="clusterRef and databaseID are immutable"
// +kubebuilder:validation:XValidation:rule="!has(self.instanceRef) || !has(self.memory)",message="set either memory or instanceRef"
// +kubebuilder:validation:XValidation:rule="!has(self.instanceRef) || !has(self.source) || has(self.source.dumps)",message="a branch or a past state gets an instance of its own, remove instanceRef"
type NeonDatabaseSpec struct {
	// +kubebuilder:validation:MinLength=1
	ClusterRef string `json:"clusterRef"`
	// DatabaseID is the stable identity in the registry and the PostgreSQL database name. A branch keeps the PostgreSQL name of its source.
	// +kubebuilder:validation:Pattern=`^[a-z]([a-z0-9-]{0,38}[a-z0-9])?$`
	// +kubebuilder:validation:XValidation:rule="!(self in ['postgres','template0','template1'])",message="reserved database name"
	DatabaseID string `json:"databaseID"`
	// PostgresVersion is the major version. Use 19 for new databases. A higher one moves the database to another instance.
	// +kubebuilder:validation:Enum=18;19
	PostgresVersion int `json:"postgresVersion"`
	// Memory gives the database an instance of its own with this request and limit. Without it, it shares one.
	// Adding or removing it moves the database.
	Memory *resource.Quantity `json:"memory,omitempty"`
	// InstanceRef puts the database into this NeonInstance. Changing it moves the database.
	// +kubebuilder:validation:MinLength=1
	InstanceRef string `json:"instanceRef,omitempty"`
	// AuthSecretRef names a Secret with username and password of the owner. The username cannot change and must be unique in the instance.
	// +kubebuilder:validation:MinLength=1
	AuthSecretRef string `json:"authSecretRef"`
	// Users can read, or read and write, but not change tables. Each one gets a Secret <name>-connection-<user>.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=100
	Users []User `json:"users,omitempty"`
	// AdoptExisting permits reusing the data of a deleted NeonDatabase with this databaseID.
	AdoptExisting bool `json:"adoptExisting,omitempty"`
	// Source starts a new databaseID as a branch, a past state or an imported dump of another one.
	Source *Source `json:"source,omitempty"`
	Backup *Backup `json:"backup,omitempty"`
	// KeepPreviousCopyFor is how many days the copy in the previous instance stays after a move, such as 7d. A time
	// before the move can be restored only from this copy. With 0d it goes as soon as the database serves again.
	// It also applies to copies that already exist.
	// +kubebuilder:validation:Pattern=`^[0-9]{1,4}d$`
	// +kubebuilder:default="7d"
	KeepPreviousCopyFor string `json:"keepPreviousCopyFor,omitempty"`
	// DeletionPolicy decides whether deleting this resource also deletes the data. Delete cannot be undone.
	// +kubebuilder:validation:Enum=Retain;Delete
	// +kubebuilder:default=Retain
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`
}

// Connection is where applications connect. The credentials are in the Secret.
type Connection struct {
	Host       string `json:"host"`
	Port       int32  `json:"port"`
	Database   string `json:"database"`
	SecretName string `json:"secretName"`
}

type UserStatus struct {
	Name  string `json:"name"`
	Ready bool   `json:"ready"`
	// SecretName is where applications read the connection of this user.
	SecretName string `json:"secretName,omitempty"`
	Message    string `json:"message,omitempty"`
}

// Recovery is what survives the loss of all local volumes.
type Recovery struct {
	// RecoverableTime covers every commit acknowledged up to then.
	RecoverableTime *metav1.Time `json:"recoverableTime,omitempty"`
	// RecoverableLSN is the last position known to be in object storage. Later commits are lost with the local volumes.
	RecoverableLSN string `json:"recoverableLSN,omitempty"`
}

type BackupStatus struct {
	// LastSuccessTime is when the newest successful dump finished.
	LastSuccessTime *metav1.Time `json:"lastSuccessTime,omitempty"`
	// LastAttemptTime is when the newest dump was scheduled.
	LastAttemptTime *metav1.Time `json:"lastAttemptTime,omitempty"`
}

type NeonDatabaseStatus struct {
	Phase Phase `json:"phase,omitempty"`
	// Message explains the phase. It is empty while everything is in order.
	Message            string `json:"message,omitempty"`
	ObservedGeneration int64  `json:"observedGeneration,omitempty"`
	// Instance is the NeonInstance that holds the database.
	Instance string `json:"instance,omitempty"`
	// PostgresVersion is the major version of that instance.
	PostgresVersion int         `json:"postgresVersion,omitempty"`
	TenantID        string      `json:"tenantID,omitempty"`
	TimelineID      string      `json:"timelineID,omitempty"`
	Connection      *Connection `json:"connection,omitempty"`
	// +listType=map
	// +listMapKey=name
	Users    []UserStatus  `json:"users,omitempty"`
	Recovery *Recovery     `json:"recovery,omitempty"`
	Backup   *BackupStatus `json:"backup,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Cluster",type=string,JSONPath=`.spec.clusterRef`
// +kubebuilder:printcolumn:name="Instance",type=string,JSONPath=`.status.instance`
// +kubebuilder:printcolumn:name="Available",type=string,JSONPath=`.status.conditions[?(@.type=="Available")].status`
// +kubebuilder:printcolumn:name="Status",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Last Backup",type=date,JSONPath=`.status.backup.lastSuccessTime`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:printcolumn:name="Message",type=string,JSONPath=`.status.message`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.size() <= 40 && self.metadata.name.matches('^[a-z]([a-z0-9-]*[a-z0-9])?$')",message="name must be a DNS label of at most 40 characters"
type NeonDatabase struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              NeonDatabaseSpec   `json:"spec"`
	Status            NeonDatabaseStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type NeonDatabaseList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NeonDatabase `json:"items"`
}
