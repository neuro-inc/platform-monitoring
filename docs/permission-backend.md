# Permission backend

Monitoring uses Platform Auth for permission checks by default.
Set the Helm value `platform.adminUrl` to the Platform Admin API base URL to enable Admin checks for jobs and capacity.
Monitoring uses the existing service token for these checks and still authenticates requests through Platform Auth.
Clear `platform.adminUrl` to restore Platform Auth permission checks.
