WITH ProviderHierarchy AS (
  SELECT 
     pgr.PROVIDERID AS providerID
    ,pgr.PROVIDERNPI AS npi
    ,pgr.LOCATIONTIN AS tin
    ,pgr.PROVIDERLASTNAME AS lastName
    ,prov.FirstName AS firstName
    ,prov.MiddleInitial AS middleName
    ,pgr.PHONENUMBER AS phoneNumber
    ,pgr.LOCATIONADDRESS1 AS address1
    ,pgr.LOCATIONADDRESS2 AS address2
    ,pgr.LOCATIONCITY AS city
    ,pgr.LOCATIONSTATE AS state
    ,pgr.LOCATIONZIP AS zipCode
    ,pgr.LOCATIONID AS practiceCode
    ,pgr.LOCATIONDESC AS practiceName
    ,pgr.LOCATIONTIN AS poCode
    ,pgr.TIER2DESC AS poName
    ,CASE WHEN pgr.PROVIDERNPI IS NULL THEN '' ELSE pgr.LOCATIONDESC END AS providerSpecialtyDescription
    ,prov.TaxonomyCode1 AS taxonomyCode1
    ,prov.HpSpecialtyCode1 AS hpSpecialtyCode1
    ,prov.ADVProviderSpecialtyCode1 AS advProviderSpecialtyCode1
    ,prov.TaxonomyCode2 AS taxonomyCode2
    ,prov.HpSpecialtyCode2 AS hpSpecialtyCode2
    ,prov.ADVProviderSpecialtyCode2 AS advProviderSpecialtyCode2
    ,prov.TaxonomyCode3 AS taxonomyCode3
    ,prov.HpSpecialtyCode3 AS hpSpecialtyCode3
    ,prov.ADVProviderSpecialtyCode3 AS advProviderSpecialtyCode3
    ,prov.TaxonomyCode4 AS taxonomyCode4
    ,prov.HpSpecialtyCode4 AS hpSpecialtyCode4
    ,prov.ADVProviderSpecialtyCode4 AS advProviderSpecialtyCode4
    ,prov.TaxonomyCode5 AS taxonomyCode5
    ,prov.HpSpecialtyCode5 AS hpSpecialtyCode5
    ,prov.ADVProviderSpecialtyCode5 AS advProviderSpecialtyCode5
    ,COALESCE(prov.PrescribePrivilege, 'Y') AS isPrescribePrivilege
    ,prov.DEA AS providerDEA
    ,prov.PayorID AS payerID
    ,prov.Contracted AS isContracted
    ,prov.ProviderHAI AS providerHAI
    ,prov.HospitalID AS hospitalID
    ,prov.ExcludeFromProviderReporting AS isExcludedFromProviderReporting
    ,prov.AltProvReporting1 AS altProvReporting1
    ,prov.AltProvReporting2 AS altProvReporting2
    ,prov.AltProvReporting3 AS altProvReporting3
    ,prov.AltProvReporting4 AS altProvReporting4
    ,prov.AltProvReporting5 AS altProvReporting5
    ,prov.AltProvReporting6 AS altProvReporting6
    ,prov.AltProvReporting7 AS altProvReporting7
    ,prov.AltProvReporting8 AS altProvReporting8
    ,prov.AltProvReporting9 AS altProvReporting9
    ,prov.AltProvReporting10 AS altProvReporting10
    ,'Targeted' AS programType
    ,'New - Targeted' AS practiceTargetedStatus
    ,COALESCE(prov.PayorID, pgr.TIER4ID) AS ProductID
    ,pgr.LOCATIONIDTYPE AS ProviderType
    ,ROW_NUMBER() OVER(PARTITION BY pgr.PROVIDERID ORDER BY pgr.STARTDATE DESC) AS RowNumber
  FROM provider_hierarchy pgr
  LEFT JOIN provider prov ON pgr.PROVIDERID = prov.ProviderID
),
ProviderHierarchyFiltered AS (
  SELECT *
  FROM ProviderHierarchy
  WHERE RowNumber = 1
),
CombinedProvider AS (
  SELECT 
     p.providerID
    ,current_timestamp() AS effectiveStartDate
    ,CAST(null AS timestamp) AS effectiveEndDate
    ,1 AS isCurrent
    ,p.npi
    ,p.tin
    ,p.lastName
    ,p.firstName
    ,p.middleName
    ,p.phoneNumber
    ,p.address1
    ,p.address2
    ,p.city
    ,p.state
    ,p.zipCode
    ,p.practiceCode
    ,p.practiceName
    ,p.poCode AS providerOrgCode
    ,p.poName AS providerOrgName
    ,p.providerSpecialtyDescription
    ,p.taxonomyCode1
    ,p.hpSpecialtyCode1
    ,p.advProviderSpecialtyCode1
    ,p.taxonomyCode2
    ,p.hpSpecialtyCode2
    ,p.advProviderSpecialtyCode2
    ,p.taxonomyCode3
    ,p.hpSpecialtyCode3
    ,p.advProviderSpecialtyCode3
    ,p.taxonomyCode4
    ,p.hpSpecialtyCode4
    ,p.advProviderSpecialtyCode4
    ,p.taxonomyCode5
    ,p.hpSpecialtyCode5
    ,p.advProviderSpecialtyCode5
    ,p.isPrescribePrivilege
    ,p.providerDEA
    ,p.payerID
    ,p.isContracted
    ,p.providerHAI
    ,p.hospitalID
    ,p.isExcludedFromProviderReporting
    ,p.altProvReporting1
    ,p.altProvReporting2
    ,p.altProvReporting3
    ,p.altProvReporting4
    ,p.altProvReporting5
    ,p.altProvReporting6
    ,p.altProvReporting7
    ,p.altProvReporting8
    ,p.altProvReporting9
    ,p.altProvReporting10
    ,p.programType
    ,p.practiceTargetedStatus
    ,p.ProductID
    ,p.ProviderType
  FROM ProviderHierarchyFiltered p
),
FinalProvider AS (
  SELECT 
      xxhash64(
         IFNULL(p.providerID,""),"|"
        ,IFNULL(p.npi,""),"|"
        ,IFNULL(p.tin,""),"|"
        ,IFNULL(p.lastName,""),"|"
        ,IFNULL(p.firstName,""),"|"
        ,IFNULL(p.middleName,""),"|"
        ,IFNULL(p.phoneNumber,""),"|"
        ,IFNULL(p.address1,""),"|"
        ,IFNULL(p.address2,""),"|"
        ,IFNULL(p.city,""),"|"
        ,IFNULL(p.state,""),"|"
        ,IFNULL(p.zipCode,""),"|"
        ,IFNULL(p.practiceCode,""),"|"
        ,IFNULL(p.practiceName,""),"|"
        ,IFNULL(p.providerOrgCode,""),"|"
        ,IFNULL(p.providerOrgName,""),"|"
        ,IFNULL(p.providerSpecialtyDescription,""),"|"
        ,IFNULL(p.taxonomyCode1,""),"|"
        ,IFNULL(p.hpSpecialtyCode1,""),"|"
        ,IFNULL(p.advProviderSpecialtyCode1,""),"|"
        ,IFNULL(p.taxonomyCode2,""),"|"
        ,IFNULL(p.hpSpecialtyCode2,""),"|"
        ,IFNULL(p.advProviderSpecialtyCode2,""),"|"
        ,IFNULL(p.taxonomyCode3,""),"|"
        ,IFNULL(p.hpSpecialtyCode3,""),"|"
        ,IFNULL(p.advProviderSpecialtyCode3,""),"|"
        ,IFNULL(p.taxonomyCode4,""),"|"
        ,IFNULL(p.hpSpecialtyCode4,""),"|"
        ,IFNULL(p.advProviderSpecialtyCode4,""),"|"
        ,IFNULL(p.taxonomyCode5,""),"|"
        ,IFNULL(p.hpSpecialtyCode5,""),"|"
        ,IFNULL(p.advProviderSpecialtyCode5,""),"|"
        ,IFNULL(p.isPrescribePrivilege,""),"|"
        ,IFNULL(p.providerDEA,""),"|"
        ,IFNULL(p.payerID,""),"|"
        ,IFNULL(p.isContracted,""),"|"
        ,IFNULL(p.providerHAI,""),"|"
        ,IFNULL(p.hospitalID,""),"|"
        ,IFNULL(p.isExcludedFromProviderReporting,""),"|"
        ,IFNULL(p.altProvReporting1,""),"|"
        ,IFNULL(p.altProvReporting2,""),"|"
        ,IFNULL(p.altProvReporting3,""),"|"
        ,IFNULL(p.altProvReporting4,""),"|"
        ,IFNULL(p.altProvReporting5,""),"|"
        ,IFNULL(p.altProvReporting6,""),"|"
        ,IFNULL(p.altProvReporting7,""),"|"
        ,IFNULL(p.altProvReporting8,""),"|"
        ,IFNULL(p.altProvReporting9,""),"|" 
        ,IFNULL(p.altProvReporting10,""),"|"
        ,IFNULL(p.programType,""),"|"
        ,IFNULL(p.practiceTargetedStatus,"")
        ,IFNULL(p.ProductID,""),"|"
        ,IFNULL(p.ProviderType,"")
     ) AS providerKey
    ,p.providerID
    ,p.effectiveStartDate
    ,p.effectiveEndDate
    ,p.isCurrent
    ,p.npi
    ,p.tin
    ,p.lastName
    ,p.firstName
    ,p.middleName
    ,p.phoneNumber
    ,p.address1
    ,p.address2
    ,p.city
    ,p.state
    ,p.zipCode
    ,p.practiceCode
    ,p.practiceName
    ,p.providerOrgCode
    ,p.providerOrgName
    ,p.providerSpecialtyDescription
    ,p.taxonomyCode1
    ,p.hpSpecialtyCode1
    ,p.advProviderSpecialtyCode1
    ,p.taxonomyCode2
    ,p.hpSpecialtyCode2
    ,p.advProviderSpecialtyCode2
    ,p.taxonomyCode3
    ,p.hpSpecialtyCode3
    ,p.advProviderSpecialtyCode3
    ,p.taxonomyCode4
    ,p.hpSpecialtyCode4
    ,p.advProviderSpecialtyCode4
    ,p.taxonomyCode5
    ,p.hpSpecialtyCode5
    ,p.advProviderSpecialtyCode5
    ,p.isPrescribePrivilege
    ,p.providerDEA
    ,p.payerID
    ,p.isContracted
    ,p.providerHAI
    ,p.hospitalID
    ,p.isExcludedFromProviderReporting
    ,p.altProvReporting1
    ,p.altProvReporting2
    ,p.altProvReporting3
    ,p.altProvReporting4
    ,p.altProvReporting5
    ,p.altProvReporting6
    ,p.altProvReporting7
    ,p.altProvReporting8
    ,p.altProvReporting9
    ,p.altProvReporting10
    ,p.programType
    ,p.practiceTargetedStatus
    ,p.ProductID
    ,p.ProviderType
  FROM CombinedProvider p
)
SELECT * FROM FinalProvider
