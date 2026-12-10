-- AlterTable
ALTER TABLE `users` ADD COLUMN `profileDirty` BOOLEAN NOT NULL DEFAULT true,
    ADD COLUMN `profileRevision` INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN `selectedDances` VARCHAR(4096) NOT NULL DEFAULT '[]',
    ADD COLUMN `selectedGenres` VARCHAR(4096) NOT NULL DEFAULT '[]';

-- AlterTable
ALTER TABLE `artists` ADD COLUMN `lookupKey` VARCHAR(191) COLLATE utf8mb4_bin NULL;

-- AlterTable
ALTER TABLE `songs` ADD COLUMN `album` VARCHAR(191) NULL,
    ADD COLUMN `lookupKey` VARCHAR(191) COLLATE utf8mb4_bin NULL,
    ADD COLUMN `releasePrecision` VARCHAR(8) NULL;

-- AlterTable
ALTER TABLE `recommendations` ADD COLUMN `categoryKey` VARCHAR(255) NOT NULL DEFAULT 'legacy',
    ADD COLUMN `position` INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN `scopeKey` VARCHAR(64) NOT NULL DEFAULT 'global';

-- CreateTable
CREATE TABLE `accounts` (
    `userId` INTEGER NOT NULL,
    `email` VARCHAR(191) NOT NULL,
    `passwordHash` VARCHAR(255) NOT NULL,
    `verified` BOOLEAN NOT NULL DEFAULT false,
    `createdAt` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),

    UNIQUE INDEX `accounts_email_key`(`email`),
    PRIMARY KEY (`userId`)
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- CreateTable
CREATE TABLE `sessions` (
    `id` VARCHAR(36) NOT NULL,
    `userId` INTEGER NOT NULL,
    `accessHash` VARCHAR(64) NOT NULL,
    `accessExpiresAt` DATETIME(3) NOT NULL,
    `expiresAt` DATETIME(3) NOT NULL,
    `revokedAt` DATETIME(3) NULL,
    `createdAt` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),

    UNIQUE INDEX `sessions_accessHash_key`(`accessHash`),
    INDEX `sessions_userId_idx`(`userId`),
    PRIMARY KEY (`id`)
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- CreateTable
CREATE TABLE `refresh_tokens` (
    `hash` VARCHAR(64) NOT NULL,
    `sessionId` VARCHAR(36) NOT NULL,
    `expiresAt` DATETIME(3) NOT NULL,
    `usedAt` DATETIME(3) NULL,

    INDEX `refresh_tokens_sessionId_idx`(`sessionId`),
    PRIMARY KEY (`hash`)
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- CreateTable
CREATE TABLE `account_tokens` (
    `hash` VARCHAR(64) NOT NULL,
    `userId` INTEGER NOT NULL,
    `purpose` VARCHAR(16) NOT NULL,
    `expiresAt` DATETIME(3) NOT NULL,
    `usedAt` DATETIME(3) NULL,

    INDEX `account_tokens_userId_purpose_idx`(`userId`, `purpose`),
    PRIMARY KEY (`hash`)
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- CreateTable
CREATE TABLE `song_interactions` (
    `id` INTEGER NOT NULL AUTO_INCREMENT,
    `userId` INTEGER NOT NULL,
    `songId` INTEGER NOT NULL,
    `type` VARCHAR(24) NOT NULL,
    `occurredAt` DATETIME(3) NOT NULL,
    `clientEventId` VARCHAR(36) NOT NULL,
    `source` VARCHAR(64) NOT NULL,

    INDEX `song_interactions_userId_occurredAt_idx`(`userId`, `occurredAt`),
    INDEX `song_interactions_songId_occurredAt_idx`(`songId`, `occurredAt`),
    UNIQUE INDEX `song_interactions_userId_clientEventId_key`(`userId`, `clientEventId`),
    PRIMARY KEY (`id`)
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- CreateTable
CREATE TABLE `generations` (
    `id` INTEGER NOT NULL AUTO_INCREMENT,
    `kind` VARCHAR(16) NOT NULL,
    `period` VARCHAR(16) NOT NULL,
    `scopeKey` VARCHAR(64) NOT NULL,
    `generatedAt` DATETIME(3) NOT NULL,
    `algorithmVersion` VARCHAR(64) NOT NULL,
    `sourceCutoff` DATETIME(3) NOT NULL,
    `profileRevision` INTEGER NULL,

    UNIQUE INDEX `generations_kind_period_scopeKey_key`(`kind`, `period`, `scopeKey`),
    PRIMARY KEY (`id`)
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- CreateTable
CREATE TABLE `job_runs` (
    `id` VARCHAR(36) NOT NULL,
    `job` VARCHAR(64) NOT NULL,
    `startedAt` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    `finishedAt` DATETIME(3) NULL,
    `status` VARCHAR(16) NOT NULL,
    `message` VARCHAR(255) NULL,

    INDEX `job_runs_job_startedAt_idx`(`job`, `startedAt`),
    PRIMARY KEY (`id`)
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- CreateIndex
CREATE INDEX `artists_lookupKey_idx` ON `artists`(`lookupKey`);

-- CreateIndex
CREATE INDEX `songs_lookupKey_artist_id_idx` ON `songs`(`lookupKey`, `artist_id`);

-- CreateIndex
CREATE UNIQUE INDEX `dancesongs_songId_dance_name_key` ON `dancesongs`(`songId`, `dance_name`);

-- CreateIndex
CREATE INDEX `charts_year_month_placement_idx` ON `charts`(`year`, `month`, `placement`);

-- CreateIndex
-- Preserve ownership/category when adopting existing publications. Duplicate associations
-- must be resolved from the preservation inventory before this migration is applied.
UPDATE `recommendations` r LEFT JOIN `users` u ON r.username=u.username
SET r.scopeKey=IF(r.username IS NULL,'global',CONCAT('user:',u.id)),
    r.categoryKey=CASE WHEN r.tag IS NOT NULL THEN CONCAT('tag:',r.tag)
                      WHEN r.dance_name IS NOT NULL THEN CONCAT('dance:',r.dance_name)
                      ELSE CONCAT('legacy:',r.id) END,
    r.position=r.id;

CREATE UNIQUE INDEX `recommendations_year_week_scopeKey_categoryKey_song_id_key` ON `recommendations`(`year`, `week`, `scopeKey`, `categoryKey`, `song_id`);

-- AddForeignKey
ALTER TABLE `accounts` ADD CONSTRAINT `accounts_userId_fkey` FOREIGN KEY (`userId`) REFERENCES `users`(`id`) ON DELETE CASCADE ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE `sessions` ADD CONSTRAINT `sessions_userId_fkey` FOREIGN KEY (`userId`) REFERENCES `accounts`(`userId`) ON DELETE CASCADE ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE `refresh_tokens` ADD CONSTRAINT `refresh_tokens_sessionId_fkey` FOREIGN KEY (`sessionId`) REFERENCES `sessions`(`id`) ON DELETE CASCADE ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE `account_tokens` ADD CONSTRAINT `account_tokens_userId_fkey` FOREIGN KEY (`userId`) REFERENCES `accounts`(`userId`) ON DELETE CASCADE ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE `song_interactions` ADD CONSTRAINT `song_interactions_userId_fkey` FOREIGN KEY (`userId`) REFERENCES `users`(`id`) ON DELETE CASCADE ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE `song_interactions` ADD CONSTRAINT `song_interactions_songId_fkey` FOREIGN KEY (`songId`) REFERENCES `songs`(`id`) ON DELETE RESTRICT ON UPDATE CASCADE;
