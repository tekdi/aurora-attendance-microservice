import { MigrationInterface, QueryRunner } from 'typeorm';

/**
 * Creates the attendance service schema, matching the existing QA database.
 *
 * Every statement only creates what is missing, so running this against an
 * existing installation changes nothing and just records the migration.
 * Not copied from QA because nothing uses them: the "uuid-ossp" extension,
 * the unused set_current_timestamp_updated_at() function and the empty
 * typeorm_migrations table.
 */
export class CreateAttendanceTable1797465600000 implements MigrationInterface {
  name = 'CreateAttendanceTable1797465600000';

  public async up(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`
      DO $$ BEGIN
        CREATE TYPE public."Attendance_scope_enum" AS ENUM ('self', 'student', 'Learner');
      EXCEPTION WHEN duplicate_object THEN NULL;
      END $$;
    `);
    await queryRunner.query(`
      DO $$ BEGIN
        CREATE TYPE public."Attendance_status_enum" AS ENUM ('present', 'absent', 'on-leave');
      EXCEPTION WHEN duplicate_object THEN NULL;
      END $$;
    `);

    await queryRunner.query(`
      CREATE OR REPLACE FUNCTION public."set_current_timestamp_updatedAt"() RETURNS trigger
        LANGUAGE plpgsql
        AS $$
      DECLARE
        _new record;
      BEGIN
        _new := NEW;
        _new."updatedAt" = NOW();
        RETURN _new;
      END;
      $$;
    `);

    await queryRunner.query(`
      CREATE TABLE IF NOT EXISTS public."Attendance" (
        attendance character varying NOT NULL,
        remark character varying(255),
        image character varying(500),
        "metaData" jsonb,
        "syncTime" character varying,
        session character varying,
        "contextId" uuid,
        context character varying(255) NOT NULL,
        "createdAt" timestamp with time zone DEFAULT now() NOT NULL,
        "updatedAt" timestamp with time zone DEFAULT now() NOT NULL,
        "attendanceId" uuid DEFAULT gen_random_uuid() NOT NULL,
        "tenantId" uuid NOT NULL,
        "userId" uuid NOT NULL,
        "attendanceDate" date DEFAULT ('now'::text)::date NOT NULL,
        latitude double precision,
        longitude double precision,
        "createdBy" uuid NOT NULL,
        "updatedBy" uuid NOT NULL,
        scope public."Attendance_scope_enum",
        status public."Attendance_status_enum",
        CONSTRAINT "PK_Attendance_attendanceId" PRIMARY KEY ("attendanceId")
      );
    `);
    await queryRunner.query(
      `CREATE INDEX IF NOT EXISTS "Attendance_tenant" ON public."Attendance" USING hash ("tenantId");`,
    );
    await queryRunner.query(
      `CREATE INDEX IF NOT EXISTS "Attendance_userId" ON public."Attendance" USING hash ("userId");`,
    );
    await queryRunner.query(`
      DO $$ BEGIN
        IF NOT EXISTS (
          SELECT 1 FROM pg_trigger
          WHERE tgname = 'set_public_Attendance_updatedAt'
            AND tgrelid = 'public."Attendance"'::regclass
        ) THEN
          CREATE TRIGGER "set_public_Attendance_updatedAt"
            BEFORE UPDATE ON public."Attendance"
            FOR EACH ROW EXECUTE FUNCTION public."set_current_timestamp_updatedAt"();
          COMMENT ON TRIGGER "set_public_Attendance_updatedAt" ON public."Attendance"
            IS 'trigger to set value of column "updatedAt" to current timestamp on row update';
        END IF;
      END $$;
    `);

    await queryRunner.query(`
      CREATE TABLE IF NOT EXISTS public."RolePermission" (
        "rolePermissionId" uuid DEFAULT gen_random_uuid() NOT NULL,
        module character varying NOT NULL,
        "apiPath" character varying NOT NULL,
        "roleTitle" character varying NOT NULL,
        "requestType" text[] NOT NULL,
        "createdAt" timestamp with time zone,
        "updatedAt" timestamp with time zone,
        "createdBy" uuid,
        "updatedBy" uuid,
        CONSTRAINT "RolePermission_pkey" PRIMARY KEY ("rolePermissionId")
      );
    `);
  }

  public async down(queryRunner: QueryRunner): Promise<void> {
    await queryRunner.query(`DROP TABLE IF EXISTS public."RolePermission"`);
    await queryRunner.query(`DROP TABLE IF EXISTS public."Attendance"`);
    await queryRunner.query(`DROP FUNCTION IF EXISTS public."set_current_timestamp_updatedAt"()`);
    await queryRunner.query(`DROP TYPE IF EXISTS public."Attendance_status_enum"`);
    await queryRunner.query(`DROP TYPE IF EXISTS public."Attendance_scope_enum"`);
  }
}
