using System;
using System.IO;
using System.IO.Abstractions;

namespace Locus.Storage
{
    /// <summary>
    /// Probes whether a physical file exists without relying on a check-then-use pattern.
    /// </summary>
    internal static class PhysicalFileProbe
    {
        /// <summary>
        /// Tries to open the file read-only. Returns <c>false</c> only when the probe is
        /// inconclusive (access denied or an I/O error); <paramref name="exists"/> reports the
        /// best known presence when the probe is conclusive.
        /// </summary>
        public static bool TryConfirm(IFileSystem fileSystem, string physicalPath, out bool exists)
        {
            exists = false;

            try
            {
                using (fileSystem.File.Open(
                    physicalPath,
                    FileMode.Open,
                    FileAccess.Read,
                    FileShare.ReadWrite | FileShare.Delete))
                {
                }

                exists = true;
                return true;
            }
            catch (FileNotFoundException)
            {
                // The open call already proved the absence; a File.Exists pre-check would only add
                // a second stat between the check and the open.
                return true;
            }
            catch (DirectoryNotFoundException)
            {
                return true;
            }
            catch (UnauthorizedAccessException)
            {
                return false;
            }
            catch (IOException)
            {
                return false;
            }
        }
    }
}
