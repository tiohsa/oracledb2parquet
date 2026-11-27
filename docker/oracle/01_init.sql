-- Initialize disposable E2E schemas in FREEPDB1.
ALTER SESSION SET CONTAINER = FREEPDB1;

DECLARE
    PROCEDURE ensure_user(p_user IN VARCHAR2, p_pwd IN VARCHAR2, p_quota IN BOOLEAN) IS
        v_count NUMBER;
    BEGIN
        SELECT COUNT(*) INTO v_count FROM dba_users WHERE username = UPPER(p_user);
        IF v_count = 0 THEN
            EXECUTE IMMEDIATE 'CREATE USER ' || p_user || ' IDENTIFIED BY "' || p_pwd || '"';
            EXECUTE IMMEDIATE 'GRANT CREATE SESSION TO ' || p_user;
            IF p_quota THEN
                EXECUTE IMMEDIATE 'GRANT CREATE TABLE TO ' || p_user;
                EXECUTE IMMEDIATE 'ALTER USER ' || p_user || ' QUOTA UNLIMITED ON USERS';
            END IF;
        END IF;
    END;
BEGIN
    ensure_user('E2E_APP', 'E2eApp_Init1!', TRUE);
    ensure_user('E2E_READER', 'E2eReader_Init1!', FALSE);
END;
/
