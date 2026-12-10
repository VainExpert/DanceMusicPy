-- Existing accounts remain NULL: never invent historical acceptance.
ALTER TABLE `accounts`
    ADD COLUMN `termsVersion` VARCHAR(32) NULL,
    ADD COLUMN `termsAcceptedAt` DATETIME(3) NULL,
    ADD COLUMN `privacyNoticeVersion` VARCHAR(32) NULL;
