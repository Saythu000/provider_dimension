-- DDL for silver.provider_hierarchy staging table
-- Staged relationship/tier provider mappings
CREATE TABLE IF NOT EXISTS new.silver.provider_hierarchy (
    ClientID string, --SENDERID
    FileID bigint,   --000000123
    LoadDateTime timestamp,--System-Generated:2026-06-29T18:15:11.043+00:00
    FileLayoutID string,--274(Static Configuration: These are configured statically during the orchestration setup in Provider_Pipeline.ipynb)
    FileLayoutDescription string,--Standard274
    
    PROVIDERID string,--(1982736452,123456789,1982736452(This is one of the most critical columns. Its value changes dynamically depending on which of the 3 exploded rows we are looking at: For Row 1 (Rendering - Doctor):
-- It is mapped from the NM1 segment of the Practitioner loop (entity_identifier_code = '1P' and entity_type_qualifier = '1').
-- Value: Dr. John Doe's NPI (1982736452).
-- For Row 2 (Billing - Clinic/Hospital):
-- It evaluates to the LOCATIONTIN (Tax Identification Number) of the billing facility.
-- Value: 123456789.
-- For Row 3 (Linkage - Relationship):
-- It evaluates to the Rendering Provider's NPI (Dr. John Doe's NPI).
-- Value: 1982736452))


    PROVIDERLASTNAME string,
    PROVIDERNPI string,
    LOCATIONGROUPID string,
    LOCATIONRANKING int,
    LOCATIONIDTYPE string,
    LOCATIONID string,
    LOCATIONDESC string,
    LOCATIONTIN string,
    LOCATIONADDRESS1 string,
    LOCATIONADDRESS2 string,
    LOCATIONCITY string,
    LOCATIONSTATE string,
    LOCATIONZIP string,
    CountyCode string,
    PhoneNumber string,
    FaxNumber string,
    ContactPerson string,
    DONOTCHASE string,
    Tier2IDType string,
    TIER2ID string,
    TIER2DESC string,
    TIER2ADDRESS1 string,
    Tier2Address2 string,
    TIER2CITY string,
    TIER2STATE string,
    TIER2ZIP string,
    Tier3IDType string,
    TIER3ID string,
    TIER3DESC string,
    Tier3Address1 string,
    Tier3Address2 string,
    Tier3City string,
    Tier3State string,
    Tier3Zip string,
    Tier4IDType string,
    Tier4ID string,
    Tier4Desc string,
    Tier4Address1 string,
    Tier4Address2 string,
    Tier4City string,
    Tier4State string,
    Tier4Zip string,
    STARTDATE timestamp,
    ENDDATE timestamp,
    HashKey string
) USING delta;
