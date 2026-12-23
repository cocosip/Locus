using System;
using System.IO.Abstractions;
using Locus.Storage.Data;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

namespace Locus.Storage.Tests
{
    public class SqliteTenantDatabaseTests
    {
        private const string SidecarPath = "/metadata/tenant/metadata.db-wal";

        [Fact]
        public void ClearReadOnlyAttributeIfNeeded_WhenFileDisappearsBeforeAttributeRead_DoesNotThrowOrWriteAttributes()
        {
            var fileSystem = new Mock<IFileSystem>();
            var file = new Mock<IFile>();
            file.Setup(f => f.Exists(SidecarPath)).Returns(true);
            fileSystem.SetupGet(fs => fs.File).Returns(file.Object);

            var fileInfo = new Mock<IFileInfo>();
            fileInfo.SetupGet(i => i.Exists).Returns(false);
            fileInfo.SetupGet(i => i.IsReadOnly).Returns(true);
            fileInfo.SetupSet(i => i.IsReadOnly = false).Throws(
                new ArgumentException("Invalid File or Directory attributes value.", "Attributes"));

            var fileInfoFactory = new Mock<IFileInfoFactory>();
            fileInfoFactory.Setup(f => f.New(SidecarPath)).Returns(fileInfo.Object);
            fileSystem.SetupGet(fs => fs.FileInfo).Returns(fileInfoFactory.Object);

            var logger = new Mock<ILogger>();

            var exception = Record.Exception(() =>
                SqliteTenantDatabase.ClearReadOnlyAttributeIfNeeded(fileSystem.Object, logger.Object, SidecarPath));

            Assert.Null(exception);
            fileInfo.VerifySet(i => i.IsReadOnly = It.IsAny<bool>(), Times.Never);
        }

        [Fact]
        public void ClearReadOnlyAttributeIfNeeded_WhenReadOnlyFileExists_ClearsReadOnlyAttribute()
        {
            var fileSystem = new Mock<IFileSystem>();
            var file = new Mock<IFile>();
            file.Setup(f => f.Exists(SidecarPath)).Returns(true);
            fileSystem.SetupGet(fs => fs.File).Returns(file.Object);

            var isReadOnly = true;
            var fileInfo = new Mock<IFileInfo>();
            fileInfo.SetupGet(i => i.Exists).Returns(true);
            fileInfo.SetupGet(i => i.IsReadOnly).Returns(() => isReadOnly);
            fileInfo.SetupSet(i => i.IsReadOnly = false).Callback(() => isReadOnly = false);

            var fileInfoFactory = new Mock<IFileInfoFactory>();
            fileInfoFactory.Setup(f => f.New(SidecarPath)).Returns(fileInfo.Object);
            fileSystem.SetupGet(fs => fs.FileInfo).Returns(fileInfoFactory.Object);

            var logger = new Mock<ILogger>();

            SqliteTenantDatabase.ClearReadOnlyAttributeIfNeeded(fileSystem.Object, logger.Object, SidecarPath);

            Assert.False(isReadOnly);
            fileInfo.VerifySet(i => i.IsReadOnly = false, Times.Once);
        }

        [Fact]
        public void ClearReadOnlyAttributeIfNeeded_WhenAttributeWriteThrowsArgumentException_DoesNotThrow()
        {
            var fileSystem = new Mock<IFileSystem>();
            var file = new Mock<IFile>();
            file.Setup(f => f.Exists(SidecarPath)).Returns(true);
            fileSystem.SetupGet(fs => fs.File).Returns(file.Object);

            var fileInfo = new Mock<IFileInfo>();
            fileInfo.SetupGet(i => i.Exists).Returns(true);
            fileInfo.SetupGet(i => i.IsReadOnly).Returns(true);
            fileInfo.SetupSet(i => i.IsReadOnly = false).Throws(
                new ArgumentException("Invalid File or Directory attributes value.", "Attributes"));

            var fileInfoFactory = new Mock<IFileInfoFactory>();
            fileInfoFactory.Setup(f => f.New(SidecarPath)).Returns(fileInfo.Object);
            fileSystem.SetupGet(fs => fs.FileInfo).Returns(fileInfoFactory.Object);

            var logger = new Mock<ILogger>();

            var exception = Record.Exception(() =>
                SqliteTenantDatabase.ClearReadOnlyAttributeIfNeeded(fileSystem.Object, logger.Object, SidecarPath));

            Assert.Null(exception);
        }
    }
}
