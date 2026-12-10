-- Transaction row locks stay held through commit/rollback, unlike an early advisory release.
CREATE TABLE `job_locks` (
    `name` VARCHAR(191) NOT NULL,
    PRIMARY KEY (`name`)
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
