// One deployment per environment. Existing private network/subnet and private DNS zones supplied by platform team.
targetScope = 'resourceGroup'
@allowed(['dev','test','prod'])
param environment string
param location string = resourceGroup().location
param factoryName string
param keyVaultName string
param sourceServerName string
param sourceDatabaseName string = 'retail_db'
param sqlAdminLogin string = 'retailplatformadmin'
@secure()
param sourceAdminPassword string
param entraAdminName string
param entraAdminObjectId string
param endpointSubnetId string
param sqlPrivateDnsZoneId string
param vaultPrivateDnsZoneId string
param dfsPrivateDnsZoneId string
param blobPrivateDnsZoneId string
param storageName string
param accessConnectorName string
param sqlSkuName string = 'GP_Gen5_2'
param sqlCapacity int = 2
var tags = { application: 'retail-etl', environment: environment }
resource factory 'Microsoft.DataFactory/factories@2018-06-01' = {
  name: factoryName
  location: location
  identity: { type: 'SystemAssigned' }
  tags: tags
  properties: { publicNetworkAccess: 'Enabled' }
}
resource runtime 'Microsoft.DataFactory/factories/integrationRuntimes@2018-06-01' = {
  parent: factory
  name: 'IR_RETAIL'
  properties: { type: 'SelfHosted', description: 'Private-network SHIR; register at least two nodes for production.' }
}
resource vault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: keyVaultName
  location: location
  tags: tags
  properties: {
    tenantId: tenant().tenantId
    sku: { family: 'A', name: 'standard' }
    enableRbacAuthorization: true
    enableSoftDelete: true
    enablePurgeProtection: true
    softDeleteRetentionInDays: 90
    publicNetworkAccess: 'Disabled'
    networkAcls: { bypass: 'None', defaultAction: 'Deny', ipRules: [], virtualNetworkRules: [] }
  }
}
resource vaultRole 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: vault
  name: guid(vault.id, factory.id, 'secrets-user')
  properties: {
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions','4633458b-17de-408a-b874-0445c86b69e6')
    principalId: factory.identity.principalId
    principalType: 'ServicePrincipal'
  }
}
resource sourceServer 'Microsoft.Sql/servers@2023-08-01-preview' = {
  name: sourceServerName
  location: location
  tags: tags
  properties: {
    administratorLogin: sqlAdminLogin
    administratorLoginPassword: sourceAdminPassword
    publicNetworkAccess: 'Disabled'
    minimalTlsVersion: '1.2'
    version: '12.0'
    administrators: { administratorType: 'ActiveDirectory', login: entraAdminName, sid: entraAdminObjectId, tenantId: tenant().tenantId, azureADOnlyAuthentication: false }
  }
}
resource sourceDb 'Microsoft.Sql/servers/databases@2023-08-01-preview' = {
  parent: sourceServer
  name: sourceDatabaseName
  location: location
  tags: tags
  sku: { name: sqlSkuName, tier: 'GeneralPurpose', family: 'Gen5', capacity: sqlCapacity }
  properties: { zoneRedundant: false }
}
resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageName
  location: location
  tags: tags
  kind: 'StorageV2'
  sku: { name: 'Standard_LRS' }
  properties: {
    isHnsEnabled: true
    supportsHttpsTrafficOnly: true
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false
    publicNetworkAccess: 'Disabled'
    networkAcls: { bypass: 'None', defaultAction: 'Deny' }
  }
}
resource blob 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: storage
  name: 'default'
  properties: {}
}
resource landing 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = {
  parent: blob
  name: 'landing'
  properties: { publicAccess: 'None' }
}
resource lake 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = {
  parent: blob
  name: 'lake'
  properties: { publicAccess: 'None' }
}
resource connector 'Microsoft.Databricks/accessConnectors@2023-05-01' = {
  name: accessConnectorName
  location: location
  identity: { type: 'SystemAssigned' }
  tags: tags
  properties: {}
}
var blobContributor = subscriptionResourceId('Microsoft.Authorization/roleDefinitions','ba92f5b4-2d11-453d-a403-e96b0029c9fe')
resource adfStorageRole 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: landing
  name: guid(landing.id, factory.id, 'blob-contributor')
  properties: { roleDefinitionId: blobContributor, principalId: factory.identity.principalId, principalType: 'ServicePrincipal' }
}
resource ucStorageRole 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage
  name: guid(storage.id, connector.id, 'blob-contributor')
  properties: { roleDefinitionId: blobContributor, principalId: connector.identity.principalId, principalType: 'ServicePrincipal' }
}
var targets = [
  { name: 'source-sql', id: sourceServer.id, group: 'sqlServer', dns: sqlPrivateDnsZoneId }
  { name: 'storage-dfs', id: storage.id, group: 'dfs', dns: dfsPrivateDnsZoneId }
  { name: 'storage-blob', id: storage.id, group: 'blob', dns: blobPrivateDnsZoneId }
  { name: 'vault', id: vault.id, group: 'vault', dns: vaultPrivateDnsZoneId }
]
resource endpoints 'Microsoft.Network/privateEndpoints@2023-09-01' = [for t in targets: {
  name: '${factoryName}-${t.name}-pe'
  location: location
  tags: tags
  properties: {
    subnet: { id: endpointSubnetId }
    privateLinkServiceConnections: [{ name: t.name, properties: { privateLinkServiceId: t.id, groupIds: [t.group] } }]
  }
}]
resource zones 'Microsoft.Network/privateEndpoints/privateDnsZoneGroups@2023-09-01' = [for (t,i) in targets: {
  parent: endpoints[i]
  name: 'default'
  properties: { privateDnsZoneConfigs: [{ name: 'default', properties: { privateDnsZoneId: t.dns } }] }
}]
output factoryResourceId string = factory.id
output sourceServerFqdn string = sourceServer.properties.fullyQualifiedDomainName
output storageUrl string = storage.properties.primaryEndpoints.dfs
output accessConnectorResourceId string = connector.id
output vaultUri string = vault.properties.vaultUri
output factoryPrincipalId string = factory.identity.principalId
