package io.tapstate.control.core;

/** Credential-free display context exposed by the authenticated Cloud read service. */
public record CloudClusterContextView(
        String organizationId, String clusterId, String organizationName, String clusterName, String region,
        String ec2PublicIp, String egressAddressStatus, String userEmail, String amplitudeApiKey) {
    public CloudClusterContextView(String organizationId, String clusterId, String organizationName, String clusterName,
            String region, String ec2PublicIp, String egressAddressStatus) {
        this(organizationId, clusterId, organizationName, clusterName, region, ec2PublicIp, egressAddressStatus, null, null);
    }

    public CloudClusterContextView(String organizationId, String clusterId, String organizationName, String clusterName,
            String region, String ec2PublicIp, String egressAddressStatus, String userEmail) {
        this(organizationId, clusterId, organizationName, clusterName, region, ec2PublicIp, egressAddressStatus, userEmail, null);
    }
}
