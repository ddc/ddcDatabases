"""Tests for persistent connection functionality."""

import pytest
import ssl as _ssl_module
import time
from ddcdatabases.core.configs import BaseOperationRetryConfig as OperationRetryConfig
from ddcdatabases.core.configs import BaseRetryConfig as RetryConfig

# noinspection PyProtectedMember
from ddcdatabases.core.persistent import (
    MongoDBPersistent,
    MSSQLPersistent,
    MySQLPersistent,
    OraclePersistent,
    PersistentConnectionConfig,
    PersistentMongoDBConnection,
    PersistentSQLAlchemyAsyncConnection,
    PersistentSQLAlchemyConnection,
    PostgreSQLPersistent,
    _persistent_connections,
    _registry_lock,
    close_all_persistent_connections,
)
from sqlalchemy.exc import SQLAlchemyError
from unittest.mock import AsyncMock, MagicMock, patch

# Test-optimized configuration with short health check interval to speed up tests
TEST_CONFIG = PersistentConnectionConfig(
    idle_timeout=300,
    health_check_interval=1,  # 1 second instead of 30 for faster tests
    auto_reconnect=False,
)


class TestPersistentConnectionConfig:
    """Test PersistentConnectionConfig dataclass."""

    def test_default_values(self):
        """Test default configuration values are None (to be filled from settings)."""
        config = PersistentConnectionConfig()
        assert config.idle_timeout is None
        assert config.health_check_interval is None
        assert config.auto_reconnect is None

    def test_custom_values(self):
        """Test custom configuration values."""
        config = PersistentConnectionConfig(
            idle_timeout=600,
            health_check_interval=60,
            auto_reconnect=False,
        )
        assert config.idle_timeout == 600
        assert config.health_check_interval == 60
        assert config.auto_reconnect is False

    def test_frozen_config(self):
        """Test that config is frozen (immutable)."""
        config = PersistentConnectionConfig()
        with pytest.raises(AttributeError):
            config.idle_timeout = 1000  # noqa


class TestPersistentSQLAlchemyConnection:
    """Test PersistentSQLAlchemyConnection class."""

    def test_initialization(self):
        """Test connection initialization."""
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="postgresql://user:pass@localhost/db",
        )
        assert conn.connection_key == "test://localhost/db"
        assert not conn.is_connected

    def test_custom_config(self):
        """Test connection with custom config."""
        config = PersistentConnectionConfig(idle_timeout=100)
        conn_retry = RetryConfig(max_retries=5)
        op_retry = OperationRetryConfig(max_retries=3, jitter=0.2)

        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="postgresql://user:pass@localhost/db",
            config=config,
            connection_retry_config=conn_retry,
            operation_retry_config=op_retry,
        )
        assert conn._config.idle_timeout == 100
        assert conn._connection_retry_config.max_retries == 5
        assert conn._operation_retry_config.max_retries == 3
        assert conn._operation_retry_config.jitter == 0.2

    def test_connect_creates_engine_and_session(self):
        """Test that connect creates engine and session."""
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="sqlite:///:memory:",  # Use in-memory SQLite for testing
            config=TEST_CONFIG,
        )

        session = conn.connect()

        assert conn.is_connected
        assert session is not None
        assert conn._engine is not None
        assert conn._session is not None

        conn.shutdown()

    def test_disconnect(self):
        """Test disconnection."""
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="postgresql://user:pass@localhost/db",
        )
        conn._session = MagicMock()
        conn._engine = MagicMock()
        conn._is_connected = True

        conn.disconnect()

        assert not conn.is_connected
        assert conn._session is None
        assert conn._engine is None

    def test_context_manager(self):
        """Test context manager usage."""
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="sqlite:///:memory:",  # Use in-memory SQLite for testing
            config=TEST_CONFIG,
        )

        with conn as session:
            assert session is not None
            assert conn.is_connected

        conn.shutdown()

    def test_shutdown(self):
        """Test shutdown method."""
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="postgresql://user:pass@localhost/db",
        )
        conn._session = MagicMock()
        conn._engine = MagicMock()
        conn._is_connected = True

        conn.shutdown()

        assert not conn.is_connected


class TestPersistentSQLAlchemyAsyncConnection:
    """Test PersistentSQLAlchemyAsyncConnection class."""

    def test_initialization(self):
        """Test async connection initialization."""
        conn = PersistentSQLAlchemyAsyncConnection(
            connection_key="test://localhost/db",
            connection_url="postgresql+asyncpg://user:pass@localhost/db",
        )
        assert conn.connection_key == "test://localhost/db"
        assert not conn.is_connected

    def test_sync_connect_raises(self):
        """Test that sync connect raises NotImplementedError."""
        conn = PersistentSQLAlchemyAsyncConnection(
            connection_key="test://localhost/db",
            connection_url="postgresql+asyncpg://user:pass@localhost/db",
        )
        with pytest.raises(NotImplementedError):
            conn.connect()

    def test_disconnect(self):
        """Test async disconnection."""
        conn = PersistentSQLAlchemyAsyncConnection(
            connection_key="test://localhost/db",
            connection_url="postgresql+asyncpg://user:pass@localhost/db",
        )
        conn._session = MagicMock()
        conn._engine = MagicMock()
        conn._is_connected = True

        conn.disconnect()

        assert not conn.is_connected


class TestPersistentMongoDBConnection:
    """Test PersistentMongoDBConnection class."""

    def test_initialization(self):
        """Test MongoDB connection initialization."""
        conn = PersistentMongoDBConnection(
            connection_key="mongodb://localhost/db",
            connection_url="mongodb://user:pass@localhost/admin",
            database="test_db",
        )
        assert conn.connection_key == "mongodb://localhost/db"
        assert conn._database == "test_db"
        assert not conn.is_connected

    @patch("pymongo.MongoClient")
    def test_connect_success(self, mock_client_class):
        """Test successful MongoDB connection."""
        mock_client = MagicMock()
        mock_db = MagicMock()
        mock_client.__getitem__ = MagicMock(return_value=mock_db)
        mock_client_class.return_value = mock_client

        # Disable auto_reconnect to avoid retry wrapper complications
        config = TEST_CONFIG
        conn = PersistentMongoDBConnection(
            connection_key="mongodb://localhost/db",
            connection_url="mongodb://user:pass@localhost/admin",
            database="test_db",
            config=config,
        )

        _ = conn.connect()

        assert conn.is_connected
        mock_client.admin.command.assert_called_with("ping")

        conn.shutdown()

    def test_disconnect(self):
        """Test MongoDB disconnection."""
        conn = PersistentMongoDBConnection(
            connection_key="mongodb://localhost/db",
            connection_url="mongodb://user:pass@localhost/admin",
            database="test_db",
        )
        conn._client = MagicMock()
        conn._db = MagicMock()
        conn._is_connected = True

        conn.disconnect()

        assert not conn.is_connected
        assert conn._client is None
        assert conn._db is None

    @patch("pymongo.MongoClient")
    def test_context_manager(self, mock_client_class):
        """Test MongoDB context manager usage."""
        mock_client = MagicMock()
        mock_db = MagicMock()
        mock_client.__getitem__ = MagicMock(return_value=mock_db)
        mock_client_class.return_value = mock_client

        # Disable auto_reconnect to avoid retry wrapper complications
        config = TEST_CONFIG
        conn = PersistentMongoDBConnection(
            connection_key="mongodb://localhost/db",
            connection_url="mongodb://user:pass@localhost/admin",
            database="test_db",
            config=config,
        )

        with conn as _:
            assert conn.is_connected


class TestPersistentClasses:
    """Test persistent connection classes with singleton pattern."""

    # noinspection PyMethodMayBeStatic
    def setup_method(self):
        """Clear persistent connections before each test."""
        close_all_persistent_connections()

    # noinspection PyMethodMayBeStatic
    def teardown_method(self):
        """Clean up after each test."""
        close_all_persistent_connections()

    def test_postgresql_persistent_sync(self):
        """Test PostgreSQLPersistent sync mode."""
        conn = PostgreSQLPersistent(
            host="localhost",
            port=5432,
            user="test",
            password="test",
            database="testdb",
            async_mode=False,
        )
        assert isinstance(conn, PersistentSQLAlchemyConnection)
        assert "postgresql" in conn.connection_key

    def test_postgresql_persistent_async(self):
        """Test PostgreSQLPersistent async mode."""
        conn = PostgreSQLPersistent(
            host="localhost",
            port=5432,
            user="test",
            password="test",
            database="testdb",
            async_mode=True,
        )
        assert isinstance(conn, PersistentSQLAlchemyAsyncConnection)

    def test_mysql_persistent_sync(self):
        """Test MySQLPersistent sync mode."""
        conn = MySQLPersistent(
            host="localhost",
            port=3306,
            user="test",
            password="test",
            database="testdb",
            async_mode=False,
        )
        assert isinstance(conn, PersistentSQLAlchemyConnection)
        assert "mysql" in conn.connection_key

    def test_mysql_persistent_async(self):
        """Test MySQLPersistent async mode."""
        conn = MySQLPersistent(
            host="localhost",
            port=3306,
            user="test",
            password="test",
            database="testdb",
            async_mode=True,
        )
        assert isinstance(conn, PersistentSQLAlchemyAsyncConnection)

    def test_mssql_persistent_sync(self):
        """Test MSSQLPersistent sync mode."""
        conn = MSSQLPersistent(
            host="localhost",
            port=1433,
            user="test",
            password="test",
            database="testdb",
            async_mode=False,
        )
        assert isinstance(conn, PersistentSQLAlchemyConnection)
        assert "mssql" in conn.connection_key

    def test_mssql_persistent_async(self):
        """Test MSSQLPersistent async mode."""
        conn = MSSQLPersistent(
            host="localhost",
            port=1433,
            user="test",
            password="test",
            database="testdb",
            async_mode=True,
        )
        assert isinstance(conn, PersistentSQLAlchemyAsyncConnection)

    def test_oracle_persistent(self):
        """Test OraclePersistent class."""
        conn = OraclePersistent(
            host="localhost",
            port=1521,
            user="test",
            password="test",
            servicename="xe",
        )
        assert isinstance(conn, PersistentSQLAlchemyConnection)
        assert "oracle" in conn.connection_key

    def test_mongodb_persistent(self):
        """Test MongoDBPersistent class."""
        conn = MongoDBPersistent(
            host="localhost",
            port=27017,
            user="test",
            password="test",
            database="testdb",
        )
        assert isinstance(conn, PersistentMongoDBConnection)
        assert "mongodb" in conn.connection_key

    def test_singleton_pattern(self):
        """Test that same params return same instance."""
        conn1 = PostgreSQLPersistent(
            host="localhost",
            user="test",
            password="test",
            database="testdb",
        )
        conn2 = PostgreSQLPersistent(
            host="localhost",
            user="test",
            password="test",
            database="testdb",
        )
        assert conn1 is conn2

    def test_different_params_different_instance(self):
        """Test that different params return different instances."""
        conn1 = PostgreSQLPersistent(
            host="localhost",
            user="test",
            password="test",
            database="testdb1",
        )
        conn2 = PostgreSQLPersistent(
            host="localhost",
            user="test",
            password="test",
            database="testdb2",
        )
        assert conn1 is not conn2


class TestCloseAllPersistentConnections:
    """Test close_all_persistent_connections function."""

    # noinspection PyMethodMayBeStatic
    def setup_method(self):
        """Clear persistent connections before each test."""
        close_all_persistent_connections()

    # noinspection PyMethodMayBeStatic
    def teardown_method(self):
        """Clean up after each test."""
        close_all_persistent_connections()

    def test_close_all_connections(self):
        """Test closing all persistent connections."""
        # Create some connections
        PostgreSQLPersistent(host="localhost", user="test", password="test", database="db1")
        MySQLPersistent(host="localhost", user="test", password="test", database="db2")

        # Close all
        close_all_persistent_connections()

        # Registry should be empty
        with _registry_lock:
            assert len(_persistent_connections) == 0

    def test_close_with_no_connections(self):
        """Test that close_all works when registry is empty."""
        # First ensure registry is clear
        close_all_persistent_connections()

        # Should not raise
        close_all_persistent_connections()

        # Registry should still be empty
        with _registry_lock:
            assert len(_persistent_connections) == 0


class TestIdleCheckerFunctionality:
    """Test idle checker thread functionality."""

    def test_idle_checker_loop_disconnects_after_timeout(self):
        """Test that idle checker disconnects after idle timeout."""
        config = PersistentConnectionConfig(
            idle_timeout=1,  # 1 second timeout
            health_check_interval=1,  # Check every second
            auto_reconnect=False,
        )
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="sqlite:///:memory:",
            config=config,
        )

        # Connect to start the idle checker
        conn.connect()
        assert conn.is_connected

        # Wait for idle timeout + health check interval + margin for CI
        time.sleep(3)

        # Should be disconnected due to idle timeout
        assert not conn.is_connected
        conn.shutdown()

    def test_idle_checker_thread_starts_correctly(self):
        """Test that idle checker thread starts with correct properties."""
        config = TEST_CONFIG
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="sqlite:///:memory:",
            config=config,
        )

        conn.connect()

        # Verify thread exists and is daemon
        assert conn._idle_checker_thread is not None
        assert conn._idle_checker_thread.is_alive()
        assert conn._idle_checker_thread.daemon is True
        assert "idle-checker" in conn._idle_checker_thread.name

        conn.shutdown()

    def test_update_last_used_updates_timestamp(self):
        """Test that _update_last_used updates the timestamp."""
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="sqlite:///:memory:",
        )

        old_time = conn._last_used
        time.sleep(0.01)
        conn._update_last_used()

        assert conn._last_used > old_time

    def test_shutdown_stops_idle_checker_thread(self):
        """Test that shutdown stops the idle checker thread."""
        config = TEST_CONFIG
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="sqlite:///:memory:",
            config=config,
        )

        conn.connect()
        assert conn._idle_checker_thread.is_alive()

        conn.shutdown()

        # Give thread time to stop
        time.sleep(0.2)
        assert not conn._idle_checker_thread.is_alive()


class TestPersistentSQLAlchemyAsyncConnectionAsync:
    """Test async methods of PersistentSQLAlchemyAsyncConnection."""

    @pytest.mark.asyncio
    async def test_async_connect_success(self):
        """Test successful async connection."""
        config = TEST_CONFIG

        # Mock the engine and session creation at class level
        mock_engine = MagicMock()
        mock_session = AsyncMock()
        mock_session.execute = AsyncMock()

        with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_engine", return_value=mock_engine):
            with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_session", return_value=mock_session):
                conn = PersistentSQLAlchemyAsyncConnection(
                    connection_key="test://localhost/db",
                    connection_url="postgresql+asyncpg://user:pass@localhost/db",
                    config=config,
                )
                session = await conn.async_connect()

                assert conn.is_connected
                assert session is mock_session

    @pytest.mark.asyncio
    async def test_async_context_manager(self):
        """Test async context manager usage."""
        config = TEST_CONFIG

        mock_engine = MagicMock()
        mock_session = AsyncMock()
        mock_session.execute = AsyncMock()

        with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_engine", return_value=mock_engine):
            with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_session", return_value=mock_session):
                conn = PersistentSQLAlchemyAsyncConnection(
                    connection_key="test://localhost/db",
                    connection_url="postgresql+asyncpg://user:pass@localhost/db",
                    config=config,
                )
                async with conn as session:
                    assert conn.is_connected
                    assert session is mock_session

    @pytest.mark.asyncio
    async def test_async_disconnect(self):
        """Test async disconnect."""
        conn = PersistentSQLAlchemyAsyncConnection(
            connection_key="test://localhost/db",
            connection_url="postgresql+asyncpg://user:pass@localhost/db",
        )

        # Setup mocked connected state
        mock_session = AsyncMock()
        mock_engine = AsyncMock()
        conn._session = mock_session
        conn._engine = mock_engine
        conn._is_connected = True

        await conn.async_disconnect()
        assert not conn.is_connected

    @pytest.mark.asyncio
    async def test_async_disconnect_internal_with_errors(self):
        """Test _async_disconnect_internal handles errors gracefully."""
        conn = PersistentSQLAlchemyAsyncConnection(
            connection_key="test://localhost/db",
            connection_url="postgresql+asyncpg://user:pass@localhost/db",
        )

        # Mock session and engine that raise errors on close
        mock_session = AsyncMock()
        mock_session.close.side_effect = Exception("Session close error")
        mock_engine = AsyncMock()
        mock_engine.dispose.side_effect = Exception("Engine dispose error")

        conn._session = mock_session
        conn._engine = mock_engine
        conn._is_connected = True

        # Should not raise, just log warnings
        await conn._async_disconnect_internal()

        assert not conn.is_connected
        assert conn._session is None
        assert conn._engine is None

    @pytest.mark.asyncio
    async def test_async_connect_reconnects_on_lost_connection(self):
        """Test that async_connect reconnects when connection is lost."""
        config = TEST_CONFIG

        # Mock for reconnection
        mock_engine = MagicMock()
        mock_session2 = AsyncMock()
        mock_session2.execute = AsyncMock()

        with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_engine", return_value=mock_engine):
            with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_session", return_value=mock_session2):
                conn = PersistentSQLAlchemyAsyncConnection(
                    connection_key="test://localhost/db",
                    connection_url="postgresql+asyncpg://user:pass@localhost/db",
                    config=config,
                )

                # Setup initial connected state with failing session
                mock_session1 = AsyncMock()
                mock_session1.execute.side_effect = SQLAlchemyError("Connection lost")
                conn._session = mock_session1
                conn._is_connected = True

                # This should detect failed connection and reconnect
                session = await conn.async_connect()
                assert conn.is_connected
                assert session is mock_session2


class TestPersistentMongoDBConnectionAdvanced:
    """Test advanced PersistentMongoDBConnection scenarios."""

    @patch("pymongo.MongoClient")
    def test_connect_reconnects_on_ping_failure(self, mock_client_class):
        """Test that connect reconnects when ping fails."""
        from pymongo.errors import PyMongoError

        mock_client = MagicMock()
        mock_db = MagicMock()
        mock_client.__getitem__ = MagicMock(return_value=mock_db)

        # First call to ping fails, second succeeds
        mock_client.admin.command.side_effect = [PyMongoError("ping failed"), None, None]
        mock_client_class.return_value = mock_client

        config = TEST_CONFIG
        conn = PersistentMongoDBConnection(
            connection_key="mongodb://localhost/db",
            connection_url="mongodb://user:pass@localhost/admin",
            database="test_db",
            config=config,
        )

        # Manually set as connected to test reconnection path
        conn._client = mock_client
        conn._db = mock_db
        conn._is_connected = True

        # This should detect ping failure and reconnect
        _ = conn.connect()

        assert conn.is_connected
        # Should have called ping at least twice (one fail, one success)
        assert mock_client.admin.command.call_count >= 2

        conn.shutdown()

    def test_disconnect_internal_handles_close_error(self):
        """Test _disconnect_internal handles client close errors."""
        conn = PersistentMongoDBConnection(
            connection_key="mongodb://localhost/db",
            connection_url="mongodb://user:pass@localhost/admin",
            database="test_db",
        )

        mock_client = MagicMock()
        mock_client.close.side_effect = Exception("Close error")
        conn._client = mock_client
        conn._db = MagicMock()
        conn._is_connected = True

        # Should not raise, just log warning
        conn._disconnect_internal()

        assert not conn.is_connected
        assert conn._client is None


class TestPersistentSQLAlchemyConnectionAdvanced:
    """Test advanced PersistentSQLAlchemyConnection scenarios."""

    def test_disconnect_internal_handles_session_close_error(self):
        """Test _disconnect_internal handles session close errors."""
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="postgresql://user:pass@localhost/db",
        )

        mock_session = MagicMock()
        mock_session.close.side_effect = Exception("Session close error")
        mock_engine = MagicMock()

        conn._session = mock_session
        conn._engine = mock_engine
        conn._is_connected = True

        # Should not raise, just log warning
        conn._disconnect_internal()

        assert not conn.is_connected
        assert conn._session is None

    def test_disconnect_internal_handles_engine_dispose_error(self):
        """Test _disconnect_internal handles engine dispose errors."""
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="postgresql://user:pass@localhost/db",
        )

        mock_session = MagicMock()
        mock_engine = MagicMock()
        mock_engine.dispose.side_effect = Exception("Engine dispose error")

        conn._session = mock_session
        conn._engine = mock_engine
        conn._is_connected = True

        # Should not raise, just log warning
        conn._disconnect_internal()

        assert not conn.is_connected
        assert conn._engine is None

    def test_connect_reconnects_on_lost_connection(self):
        """Test that connect reconnects when SELECT 1 fails."""
        config = TEST_CONFIG
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="sqlite:///:memory:",
            config=config,
        )

        # First connect
        session1 = conn.connect()
        assert conn.is_connected

        # Simulate connection loss
        with patch.object(session1, "execute", side_effect=SQLAlchemyError("Connection lost")):
            # This should trigger reconnection
            session2 = conn.connect()
            assert conn.is_connected
            assert session2 is not None

        conn.shutdown()


class TestSyncConnectSessionReuse:
    """Test that connect() reuses existing valid session."""

    def test_connect_reuses_valid_session(self):
        """Test that a second connect() call reuses the existing session when healthy."""
        config = TEST_CONFIG
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="sqlite:///:memory:",
            config=config,
        )

        session1 = conn.connect()
        session2 = conn.connect()

        assert session1 is session2
        assert conn.is_connected

        conn.shutdown()


class TestSyncConnectAutoReconnect:
    """Test auto_reconnect=True branches in sync connect."""

    def test_connect_with_auto_reconnect(self):
        """Test connect() with auto_reconnect enabled uses retry_operation."""
        config = PersistentConnectionConfig(
            idle_timeout=300,
            health_check_interval=1,
            auto_reconnect=True,
        )
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="sqlite:///:memory:",
            config=config,
        )

        session = conn.connect()
        assert conn.is_connected
        assert session is not None

        conn.shutdown()


class TestSyncExecuteWithRetry:
    """Test execute_with_retry for sync connections."""

    def test_execute_with_retry_success(self):
        """Test execute_with_retry commits on success."""
        config = TEST_CONFIG
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="sqlite:///:memory:",
            config=config,
        )

        def operation(session):
            return "result"

        result = conn.execute_with_retry(operation)
        assert result == "result"
        assert conn.is_connected

        conn.shutdown()

    def test_execute_with_retry_failure_rollback(self):
        """Test execute_with_retry rolls back on failure."""
        config = TEST_CONFIG
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="sqlite:///:memory:",
            config=config,
        )

        def failing_operation(session):
            raise ValueError("operation failed")

        with pytest.raises(ValueError, match="operation failed"):
            conn.execute_with_retry(failing_operation)

        conn.shutdown()

    def test_execute_with_retry_auto_reconnect(self):
        """Test execute_with_retry with auto_reconnect enabled."""
        config = PersistentConnectionConfig(
            idle_timeout=300,
            health_check_interval=1,
            auto_reconnect=True,
        )
        conn = PersistentSQLAlchemyConnection(
            connection_key="test://localhost/db",
            connection_url="sqlite:///:memory:",
            config=config,
        )

        def operation(session):
            return 42

        result = conn.execute_with_retry(operation)
        assert result == 42

        conn.shutdown()


class TestAsyncExecuteWithRetry:
    """Test execute_with_retry for async connections."""

    @pytest.mark.asyncio
    async def test_async_execute_with_retry_success(self):
        """Test async execute_with_retry commits on success."""
        config = TEST_CONFIG

        mock_engine = MagicMock()
        mock_session = AsyncMock()
        mock_session.execute = AsyncMock()
        mock_session.commit = AsyncMock()
        mock_session.rollback = AsyncMock()

        with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_engine", return_value=mock_engine):
            with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_session", return_value=mock_session):
                conn = PersistentSQLAlchemyAsyncConnection(
                    connection_key="test://localhost/db",
                    connection_url="postgresql+asyncpg://user:pass@localhost/db",
                    config=config,
                )

                def operation(session):
                    return "async_result"

                result = await conn.execute_with_retry(operation)
                assert result == "async_result"
                mock_session.commit.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_async_execute_with_retry_failure_rollback(self):
        """Test async execute_with_retry rolls back on failure."""
        config = TEST_CONFIG

        mock_engine = MagicMock()
        mock_session = AsyncMock()
        mock_session.execute = AsyncMock()
        mock_session.commit = AsyncMock()
        mock_session.rollback = AsyncMock()

        with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_engine", return_value=mock_engine):
            with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_session", return_value=mock_session):
                conn = PersistentSQLAlchemyAsyncConnection(
                    connection_key="test://localhost/db",
                    connection_url="postgresql+asyncpg://user:pass@localhost/db",
                    config=config,
                )

                def failing_operation(session):
                    raise ValueError("async op failed")

                with pytest.raises(ValueError, match="async op failed"):
                    await conn.execute_with_retry(failing_operation)

                mock_session.rollback.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_async_execute_with_retry_auto_reconnect(self):
        """Test async execute_with_retry with auto_reconnect enabled."""
        config = PersistentConnectionConfig(
            idle_timeout=300,
            health_check_interval=1,
            auto_reconnect=True,
        )

        mock_engine = MagicMock()
        mock_session = AsyncMock()
        mock_session.execute = AsyncMock()
        mock_session.commit = AsyncMock()
        mock_session.rollback = AsyncMock()

        with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_engine", return_value=mock_engine):
            with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_session", return_value=mock_session):
                conn = PersistentSQLAlchemyAsyncConnection(
                    connection_key="test://localhost/db",
                    connection_url="postgresql+asyncpg://user:pass@localhost/db",
                    config=config,
                )

                def operation(session):
                    return "retried"

                result = await conn.execute_with_retry(operation)
                assert result == "retried"

    @pytest.mark.asyncio
    async def test_async_execute_with_retry_coroutine_result(self):
        """Test async execute_with_retry handles coroutine return values."""
        config = TEST_CONFIG

        mock_engine = MagicMock()
        mock_session = AsyncMock()
        mock_session.execute = AsyncMock()
        mock_session.commit = AsyncMock()
        mock_session.rollback = AsyncMock()

        with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_engine", return_value=mock_engine):
            with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_session", return_value=mock_session):
                conn = PersistentSQLAlchemyAsyncConnection(
                    connection_key="test://localhost/db",
                    connection_url="postgresql+asyncpg://user:pass@localhost/db",
                    config=config,
                )

                async def async_operation(session):
                    return "coroutine_result"

                result = await conn.execute_with_retry(async_operation)
                assert result == "coroutine_result"


class TestAsyncConnectSessionReuse:
    """Test async connect() session reuse path."""

    @pytest.mark.asyncio
    async def test_async_connect_reuses_valid_session(self):
        """Test that a second async_connect() reuses the existing session when healthy."""
        config = TEST_CONFIG

        mock_engine = MagicMock()
        mock_session = AsyncMock()
        mock_session.execute = AsyncMock()

        with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_engine", return_value=mock_engine):
            with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_session", return_value=mock_session):
                conn = PersistentSQLAlchemyAsyncConnection(
                    connection_key="test://localhost/db",
                    connection_url="postgresql+asyncpg://user:pass@localhost/db",
                    config=config,
                )

                session1 = await conn.async_connect()
                session2 = await conn.async_connect()

                assert session1 is session2


class TestAsyncConnectAutoReconnect:
    """Test async auto_reconnect=True branch."""

    @pytest.mark.asyncio
    async def test_async_connect_with_auto_reconnect(self):
        """Test async_connect() with auto_reconnect enabled uses retry_operation_async."""
        config = PersistentConnectionConfig(
            idle_timeout=300,
            health_check_interval=1,
            auto_reconnect=True,
        )

        mock_engine = MagicMock()
        mock_session = AsyncMock()
        mock_session.execute = AsyncMock()

        with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_engine", return_value=mock_engine):
            with patch.object(PersistentSQLAlchemyAsyncConnection, "_create_session", return_value=mock_session):
                conn = PersistentSQLAlchemyAsyncConnection(
                    connection_key="test://localhost/db",
                    connection_url="postgresql+asyncpg://user:pass@localhost/db",
                    config=config,
                )

                session = await conn.async_connect()
                assert conn.is_connected
                assert session is mock_session


class TestMongoDBConnectSessionReuse:
    """Test MongoDB connect() session reuse path."""

    @patch("pymongo.MongoClient")
    def test_mongodb_connect_reuses_valid_connection(self, mock_client_class):
        """Test that a second connect() reuses the existing MongoDB connection."""
        mock_client = MagicMock()
        mock_db = MagicMock()
        mock_client.__getitem__ = MagicMock(return_value=mock_db)
        mock_client_class.return_value = mock_client

        config = TEST_CONFIG
        conn = PersistentMongoDBConnection(
            connection_key="mongodb://localhost/db",
            connection_url="mongodb://user:pass@localhost/admin",
            database="test_db",
            config=config,
        )

        db1 = conn.connect()
        db2 = conn.connect()

        assert db1 is db2
        assert conn.is_connected

        conn.shutdown()


class TestMongoDBConnectAutoReconnect:
    """Test MongoDB auto_reconnect=True branch."""

    @patch("pymongo.MongoClient")
    def test_mongodb_connect_with_auto_reconnect(self, mock_client_class):
        """Test MongoDB connect() with auto_reconnect enabled."""
        mock_client = MagicMock()
        mock_db = MagicMock()
        mock_client.__getitem__ = MagicMock(return_value=mock_db)
        mock_client_class.return_value = mock_client

        config = PersistentConnectionConfig(
            idle_timeout=300,
            health_check_interval=1,
            auto_reconnect=True,
        )
        conn = PersistentMongoDBConnection(
            connection_key="mongodb://localhost/db",
            connection_url="mongodb://user:pass@localhost/admin",
            database="test_db",
            config=config,
        )

        db = conn.connect()
        assert conn.is_connected
        assert db is mock_db

        conn.shutdown()


class TestCloseAllWithErrors:
    """Test close_all_persistent_connections with shutdown errors."""

    # noinspection PyMethodMayBeStatic
    def setup_method(self):
        close_all_persistent_connections()

    # noinspection PyMethodMayBeStatic
    def teardown_method(self):
        close_all_persistent_connections()

    def test_close_all_handles_shutdown_errors(self):
        """Test that close_all handles errors during shutdown gracefully."""
        mock_conn = MagicMock()
        mock_conn.shutdown.side_effect = Exception("Shutdown failed")

        with _registry_lock:
            _persistent_connections["test://error/db"] = mock_conn

        # Should not raise
        close_all_persistent_connections()

        with _registry_lock:
            assert len(_persistent_connections) == 0


class TestAsyncCreateEngineAndSession:
    """Test async _create_engine and _create_session methods."""

    def test_async_create_session(self):
        """Test that _create_session returns an AsyncSession."""
        from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

        mock_engine = MagicMock(spec=AsyncEngine)

        conn = PersistentSQLAlchemyAsyncConnection(
            connection_key="test://localhost/db",
            connection_url="postgresql+asyncpg://user:pass@localhost/db",
        )
        session = conn._create_session(mock_engine)

        assert isinstance(session, AsyncSession)


class TestRetrySettingsIntegration:
    """Test retry settings in settings classes."""

    def test_postgresql_retry_settings(self):
        """Test PostgreSQL settings include retry fields."""
        from ddcdatabases.core.settings import PostgreSQLSettings

        settings = PostgreSQLSettings()
        assert hasattr(settings, "connection_enable_retry")
        assert hasattr(settings, "connection_max_retries")
        assert hasattr(settings, "connection_initial_retry_delay")
        assert hasattr(settings, "connection_max_retry_delay")
        assert hasattr(settings, "operation_enable_retry")
        assert hasattr(settings, "operation_max_retries")
        assert hasattr(settings, "operation_initial_retry_delay")
        assert hasattr(settings, "operation_max_retry_delay")
        assert hasattr(settings, "operation_jitter")
        assert hasattr(settings, "connection_disconnect_idle_timeout")

        assert settings.connection_enable_retry is True
        assert settings.connection_max_retries == 3
        assert settings.connection_initial_retry_delay == pytest.approx(1.0)
        assert settings.connection_max_retry_delay == pytest.approx(30.0)
        assert settings.operation_enable_retry is True
        assert settings.operation_max_retries == 3
        assert settings.operation_initial_retry_delay == pytest.approx(0.5)
        assert settings.operation_max_retry_delay == pytest.approx(10.0)
        assert settings.operation_jitter == pytest.approx(0.1)
        assert settings.connection_disconnect_idle_timeout == 300

    def test_mysql_retry_settings(self):
        """Test MySQL settings include retry fields."""
        from ddcdatabases.core.settings import MySQLSettings

        settings = MySQLSettings()
        assert settings.connection_enable_retry is True
        assert settings.connection_max_retries == 3
        assert settings.operation_enable_retry is True
        assert settings.operation_max_retries == 3
        assert settings.connection_disconnect_idle_timeout == 300

    def test_mssql_retry_settings(self):
        """Test MSSQL settings include retry fields."""
        from ddcdatabases.core.settings import MSSQLSettings

        settings = MSSQLSettings()
        assert settings.connection_enable_retry is True
        assert settings.connection_max_retries == 3
        assert settings.operation_enable_retry is True
        assert settings.operation_max_retries == 3
        assert settings.connection_disconnect_idle_timeout == 300

    def test_oracle_retry_settings(self):
        """Test Oracle settings include retry fields."""
        from ddcdatabases.core.settings import OracleSettings

        settings = OracleSettings()
        assert settings.connection_enable_retry is True
        assert settings.connection_max_retries == 3
        assert settings.operation_enable_retry is True
        assert settings.operation_max_retries == 3
        assert settings.connection_disconnect_idle_timeout == 300

    def test_mongodb_retry_settings(self):
        """Test MongoDB settings include retry fields."""
        from ddcdatabases.core.settings import MongoDBSettings

        settings = MongoDBSettings()
        assert settings.connection_enable_retry is True
        assert settings.connection_max_retries == 3
        assert settings.operation_enable_retry is True
        assert settings.operation_max_retries == 3
        assert settings.connection_disconnect_idle_timeout == 300

    def test_sqlite_retry_settings(self):
        """Test SQLite settings include retry fields (minimal)."""
        from ddcdatabases.core.settings import SQLiteSettings

        settings = SQLiteSettings()
        assert settings.connection_enable_retry is False  # SQLite disabled by default
        assert settings.connection_max_retries == 1  # Minimal retries for file-based DB
        assert settings.operation_enable_retry is False  # SQLite disabled by default
        assert settings.operation_max_retries == 1  # Minimal retries for file-based DB


def _write_certs(tmp_path):
    """Real files on disk: a connection attempt now verifies the paths it hands the driver."""
    paths = []
    for name in ("ca.pem", "client.crt", "client.key"):
        target = tmp_path / name
        target.write_text("x")
        paths.append(str(target))
    return paths


def _mock_retry_settings(settings, overrides):
    """Numeric retry fields, which the persistent classes merge with settings."""
    settings.connection_enable_retry = overrides.get("connection_enable_retry", False)
    settings.connection_max_retries = overrides.get("connection_max_retries", 3)
    settings.connection_initial_retry_delay = overrides.get("connection_initial_retry_delay", 1.0)
    settings.connection_max_retry_delay = overrides.get("connection_max_retry_delay", 30.0)
    settings.operation_enable_retry = overrides.get("operation_enable_retry", False)
    settings.operation_max_retries = overrides.get("operation_max_retries", 3)
    settings.operation_initial_retry_delay = overrides.get("operation_initial_retry_delay", 0.5)
    settings.operation_max_retry_delay = overrides.get("operation_max_retry_delay", 10.0)
    settings.operation_jitter = overrides.get("operation_jitter", 0.1)
    return settings


def _mock_pg_settings(**overrides):
    """Create a mock PostgreSQL settings object with SSL defaults."""
    settings = MagicMock()
    settings.host = overrides.get("host", "localhost")
    settings.port = overrides.get("port", 5432)
    settings.user = overrides.get("user", "postgres")
    settings.password = overrides.get("password", "password")
    settings.database = overrides.get("database", "testdb")
    settings.ssl_mode = overrides.get("ssl_mode", "disable")
    settings.ssl_ca_cert_path = overrides.get("ssl_ca_cert_path", None)
    settings.ssl_client_cert_path = overrides.get("ssl_client_cert_path", None)
    settings.ssl_client_key_path = overrides.get("ssl_client_key_path", None)
    settings.persistent_idle_timeout = overrides.get("persistent_idle_timeout", 300)
    settings.persistent_health_check_interval = overrides.get("persistent_health_check_interval", 30)
    settings.persistent_auto_reconnect = overrides.get("persistent_auto_reconnect", False)
    return _mock_retry_settings(settings, overrides)


def _mock_mysql_settings(**overrides):
    """Create a mock MySQL settings object with SSL defaults."""
    settings = MagicMock()
    settings.host = overrides.get("host", "localhost")
    settings.port = overrides.get("port", 3306)
    settings.user = overrides.get("user", "root")
    settings.password = overrides.get("password", "password")
    settings.database = overrides.get("database", "testdb")
    settings.ssl_mode = overrides.get("ssl_mode", "DISABLED")
    settings.ssl_ca_cert_path = overrides.get("ssl_ca_cert_path", None)
    settings.ssl_client_cert_path = overrides.get("ssl_client_cert_path", None)
    settings.ssl_client_key_path = overrides.get("ssl_client_key_path", None)
    settings.persistent_idle_timeout = overrides.get("persistent_idle_timeout", 300)
    settings.persistent_health_check_interval = overrides.get("persistent_health_check_interval", 30)
    settings.persistent_auto_reconnect = overrides.get("persistent_auto_reconnect", False)
    return _mock_retry_settings(settings, overrides)


def _mock_mssql_settings(**overrides):
    """Create a mock MSSQL settings object with SSL defaults."""
    settings = MagicMock()
    settings.host = overrides.get("host", "localhost")
    settings.port = overrides.get("port", 1433)
    settings.user = overrides.get("user", "sa")
    settings.password = overrides.get("password", "password")
    settings.database = overrides.get("database", "master")
    settings.ssl_encrypt = overrides.get("ssl_encrypt", False)
    settings.ssl_trust_server_certificate = overrides.get("ssl_trust_server_certificate", True)
    settings.ssl_ca_cert_path = overrides.get("ssl_ca_cert_path", None)
    settings.persistent_idle_timeout = overrides.get("persistent_idle_timeout", 300)
    settings.persistent_health_check_interval = overrides.get("persistent_health_check_interval", 30)
    settings.persistent_auto_reconnect = overrides.get("persistent_auto_reconnect", False)
    return _mock_retry_settings(settings, overrides)


class TestAsyncCreateEngine:
    """Test PersistentSQLAlchemyAsyncConnection._create_engine."""

    @patch("ddcdatabases.core.persistent.create_async_engine")
    def test_create_async_engine_called(self, mock_create_async_engine):
        """Test that _create_engine calls create_async_engine with correct args."""
        mock_engine = MagicMock()
        mock_create_async_engine.return_value = mock_engine

        conn = PersistentSQLAlchemyAsyncConnection(
            connection_key="test://localhost/db",
            connection_url="postgresql+asyncpg://localhost/test",
            engine_args={"echo": True},
        )

        engine = conn._create_engine()

        assert engine is mock_engine
        mock_create_async_engine.assert_called_once_with(
            "postgresql+asyncpg://localhost/test",
            echo=True,
        )


class TestPostgreSQLSSLAsync:
    """Tests for PostgreSQL SSL configuration in async mode."""

    def setup_method(self):
        close_all_persistent_connections()

    def teardown_method(self):
        close_all_persistent_connections()

    @patch("ddcdatabases.core.persistent.get_postgresql_settings")
    def test_ssl_verify_full_with_ca_cert_creates_ssl_context(self, mock_get_settings):
        """Test async ssl_mode=verify-full with CA cert creates SSLContext."""
        mock_get_settings.return_value = _mock_pg_settings(
            ssl_mode="verify-full",
            ssl_ca_cert_path="/path/to/ca.pem",
        )

        with patch.object(_ssl_module.SSLContext, "load_verify_locations"):
            conn = PostgreSQLPersistent(
                host="localhost",
                user="test",
                password="test",
                database="testdb",
                async_mode=True,
            )

        assert isinstance(conn, PersistentSQLAlchemyAsyncConnection)
        connect_args = conn._engine_args.get("connect_args", {})
        assert "ssl" in connect_args
        assert isinstance(connect_args["ssl"], _ssl_module.SSLContext)

    @patch("ddcdatabases.core.persistent.get_postgresql_settings")
    def test_ssl_verify_full_with_client_certs_loads_cert_chain(self, mock_get_settings):
        """Test async ssl_mode=verify-full with client certs calls load_cert_chain."""
        mock_get_settings.return_value = _mock_pg_settings(
            ssl_mode="verify-full",
            ssl_ca_cert_path="/path/to/ca.pem",
            ssl_client_cert_path="/path/to/client.crt",
            ssl_client_key_path="/path/to/client.key",
        )

        with (
            patch.object(_ssl_module.SSLContext, "load_verify_locations"),
            patch.object(_ssl_module.SSLContext, "load_cert_chain") as mock_load_cert,
        ):
            conn = PostgreSQLPersistent(
                host="localhost",
                user="test",
                password="test",
                database="testdb",
                async_mode=True,
            )

        assert isinstance(conn, PersistentSQLAlchemyAsyncConnection)
        mock_load_cert.assert_called_once_with(
            certfile="/path/to/client.crt",
            keyfile="/path/to/client.key",
        )

    @patch("ddcdatabases.core.persistent.get_postgresql_settings")
    def test_ssl_verify_full_no_ca_cert_passes_ssl_mode_directly(self, mock_get_settings):
        """Test async ssl_mode=verify-full with no CA cert passes ssl_mode string."""
        mock_get_settings.return_value = _mock_pg_settings(
            ssl_mode="verify-full",
        )

        conn = PostgreSQLPersistent(
            host="localhost",
            user="test",
            password="test",
            database="testdb",
            async_mode=True,
        )

        assert isinstance(conn, PersistentSQLAlchemyAsyncConnection)
        connect_args = conn._engine_args.get("connect_args", {})
        assert connect_args.get("ssl") == "verify-full"


class TestPostgreSQLSSLSync:
    """Tests for PostgreSQL SSL configuration in sync mode."""

    def setup_method(self):
        close_all_persistent_connections()

    def teardown_method(self):
        close_all_persistent_connections()

    @patch("ddcdatabases.core.persistent.get_postgresql_settings")
    def test_ssl_verify_full_with_all_certs_populates_connect_args(self, mock_get_settings, tmp_path):
        """Test sync ssl_mode=verify-full with CA/client certs populates connect_args."""
        ca, crt, key = _write_certs(tmp_path)
        mock_get_settings.return_value = _mock_pg_settings(
            ssl_mode="verify-full",
            ssl_ca_cert_path=ca,
            ssl_client_cert_path=crt,
            ssl_client_key_path=key,
        )

        conn = PostgreSQLPersistent(
            host="localhost",
            user="test",
            password="test",
            database="testdb",
            async_mode=False,
        )

        assert isinstance(conn, PersistentSQLAlchemyConnection)
        connect_args = conn._engine_args.get("connect_args", {})
        assert connect_args["sslmode"] == "verify-full"
        assert connect_args["sslrootcert"] == ca
        assert connect_args["sslcert"] == crt
        assert connect_args["sslkey"] == key

    @patch("ddcdatabases.core.persistent.get_postgresql_settings")
    def test_ssl_verify_full_no_certs_only_sslmode(self, mock_get_settings):
        """Test sync ssl_mode=verify-full with no certs only sets sslmode."""
        mock_get_settings.return_value = _mock_pg_settings(
            ssl_mode="verify-full",
        )

        conn = PostgreSQLPersistent(
            host="localhost",
            user="test",
            password="test",
            database="testdb",
            async_mode=False,
        )

        assert isinstance(conn, PersistentSQLAlchemyConnection)
        connect_args = conn._engine_args.get("connect_args", {})
        assert connect_args["sslmode"] == "verify-full"
        assert "sslrootcert" not in connect_args
        assert "sslcert" not in connect_args
        assert "sslkey" not in connect_args


class TestMySQLSSL:
    """Tests for MySQL SSL configuration."""

    def setup_method(self):
        close_all_persistent_connections()

    def teardown_method(self):
        close_all_persistent_connections()

    @patch("ddcdatabases.core.persistent.get_mysql_settings")
    def test_ssl_with_all_certs_populates_connect_args(self, mock_get_settings, tmp_path):
        """Test MySQL SSL with CA/client certs populates connect_args."""
        ca, crt, key = _write_certs(tmp_path)
        mock_get_settings.return_value = _mock_mysql_settings(
            ssl_mode="REQUIRED",
            ssl_ca_cert_path=ca,
            ssl_client_cert_path=crt,
            ssl_client_key_path=key,
        )

        conn = MySQLPersistent(
            host="localhost",
            user="test",
            password="test",
            database="testdb",
            async_mode=False,
        )

        assert isinstance(conn, PersistentSQLAlchemyConnection)
        connect_args = conn._engine_args.get("connect_args", {})
        ssl_dict = connect_args.get("ssl", {})
        assert ssl_dict["ca"] == ca
        assert ssl_dict["cert"] == crt
        assert ssl_dict["key"] == key

    @patch("ddcdatabases.core.persistent.get_mysql_settings")
    def test_ssl_with_ca_only(self, mock_get_settings, tmp_path):
        """Test MySQL SSL with only CA cert."""
        ca, _crt, _key = _write_certs(tmp_path)
        mock_get_settings.return_value = _mock_mysql_settings(
            ssl_mode="REQUIRED",
            ssl_ca_cert_path=ca,
        )

        conn = MySQLPersistent(
            host="localhost",
            user="test",
            password="test",
            database="testdb",
            async_mode=False,
        )

        assert isinstance(conn, PersistentSQLAlchemyConnection)
        connect_args = conn._engine_args.get("connect_args", {})
        ssl_dict = connect_args.get("ssl", {})
        assert ssl_dict["ca"] == ca
        assert "cert" not in ssl_dict
        assert "key" not in ssl_dict


class TestMSSQLSSLCACert:
    """Tests for MSSQL SSL CA cert path."""

    def setup_method(self):
        close_all_persistent_connections()

    def teardown_method(self):
        close_all_persistent_connections()

    @patch("ddcdatabases.core.persistent.get_mssql_settings")
    def test_ssl_ca_cert_path_sets_server_certificate(self, mock_get_settings, tmp_path):
        """Test with ssl_ca_cert_path set puts ServerCertificate in connection URL query."""
        ca, _crt, _key = _write_certs(tmp_path)
        mock_get_settings.return_value = _mock_mssql_settings(
            ssl_ca_cert_path=ca,
        )

        conn = MSSQLPersistent(
            host="localhost",
            user="test",
            password="test",
            database="testdb",
            async_mode=False,
        )

        assert isinstance(conn, PersistentSQLAlchemyConnection)
        url = conn._connection_url
        assert "ServerCertificate" in str(url)


class TestPersistentRetryConfigsResolveAgainstSettings:
    """A persistent connection must honour the retry settings, not discard them."""

    def setup_method(self):
        close_all_persistent_connections()

    def teardown_method(self):
        close_all_persistent_connections()

    @patch("ddcdatabases.core.persistent.get_postgresql_settings")
    def test_settings_reach_the_retry_configs(self, mock_get_settings):
        mock_get_settings.return_value = _mock_pg_settings(
            connection_enable_retry=True,
            connection_max_retries=7,
            operation_enable_retry=True,
            operation_max_retries=9,
            operation_jitter=0.25,
        )

        conn = PostgreSQLPersistent(host="h", user="u", password="p", database="d")

        assert conn._connection_retry_config.enable_retry is True
        assert conn._connection_retry_config.max_retries == 7
        assert conn._operation_retry_config.enable_retry is True
        assert conn._operation_retry_config.max_retries == 9
        assert conn._operation_retry_config.jitter == 0.25

    @patch("ddcdatabases.core.persistent.get_postgresql_settings")
    def test_an_explicit_field_still_wins_over_settings(self, mock_get_settings):
        mock_get_settings.return_value = _mock_pg_settings(operation_enable_retry=True, operation_max_retries=9)

        conn = PostgreSQLPersistent(
            host="h",
            user="u",
            password="p",
            database="d",
            operation_retry_config=OperationRetryConfig(max_retries=2),
        )

        assert conn._operation_retry_config.max_retries == 2
        assert conn._operation_retry_config.enable_retry is True

    @patch("ddcdatabases.core.persistent.get_mongodb_settings")
    def test_the_mongo_path_resolves_too(self, mock_get_settings):
        mock_get_settings.return_value = _mock_retry_settings(
            MagicMock(host="h", port=27017, user="u", password="p", database="d", persistent_auto_reconnect=False),
            {"operation_enable_retry": True, "operation_max_retries": 4},
        )

        conn = MongoDBPersistent(host="h", user="u", password="p", database="d")

        assert conn._operation_retry_config.enable_retry is True
        assert conn._operation_retry_config.max_retries == 4
