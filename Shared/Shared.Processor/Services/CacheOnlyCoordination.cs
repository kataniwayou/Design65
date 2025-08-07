using System.Collections.Concurrent;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Shared.Correlation;
using Shared.Extensions;
using Shared.Processor.Interfaces;
using Shared.Processor.Models;
using Shared.Processor.Utilities;
using Shared.Services;

namespace Shared.Processor.Services;

/// <summary>
/// Coordination strategy for file-consuming processing modes
/// Uses cache-only tracking without file system operations
/// Suitable for: Delete, BackupAndDelete
/// </summary>
public class CacheOnlyCoordination : IProcessingModeCoordination
{
    private readonly ICacheService _cacheService;
    private readonly string _podId;
    private readonly ILogger<CacheOnlyCoordination> _logger;
    
    private const string FILE_CLAIMS_MAP = "file-processing-claims";
    private const string PROCESSED_FILES_MAP = "processed-files-tracking";
    private const int DEFAULT_CLAIM_TIMEOUT_MINUTES = 10;
    private const int DEFAULT_TRACKING_HOURS = 24;
    private const int DEFAULT_MAX_CONCURRENT_FILES = 20; // Higher for cache-only

    public FileProcessingMode ProcessingMode { get; }

    public CacheOnlyCoordination(
        ICacheService cacheService,
        IConfiguration configuration,
        ILogger<CacheOnlyCoordination> logger,
        FileProcessingMode processingMode)
    {
        _cacheService = cacheService;
        _podId = Environment.MachineName + "-" + Environment.ProcessId;
        _logger = logger;
        ProcessingMode = processingMode;
    }

    public async Task<List<string>> ProcessFilesAsync(
        string directoryPath,
        string searchPattern,
        Func<string, Task> fileProcessor,
        CancellationToken cancellationToken = default)
    {
        var processedFiles = new ConcurrentBag<string>();
        
        _logger.LogInformationWithCorrelation(
            "Starting cache-only coordination for directory: {DirectoryPath}, Pattern: {SearchPattern}, Mode: {ProcessingMode}",
            directoryPath, searchPattern, ProcessingMode);

        try
        {
            // Discover files using pattern expander
            var allFiles = FilePatternExpander.EnumerateFiles(directoryPath, searchPattern).ToList();
            
            if (allFiles.Count == 0)
            {
                _logger.LogInformationWithCorrelation(
                    "No files found matching pattern: {SearchPattern} in directory: {DirectoryPath}",
                    searchPattern, directoryPath);
                return new List<string>();
            }

            _logger.LogInformationWithCorrelation(
                "Found {FileCount} files to process in directory: {DirectoryPath}",
                allFiles.Count, directoryPath);

            // Process files with higher concurrency (no file system coordination needed)
            using var semaphore = new SemaphoreSlim(DEFAULT_MAX_CONCURRENT_FILES, DEFAULT_MAX_CONCURRENT_FILES);
            
            var tasks = allFiles.Select(async filePath =>
            {
                await semaphore.WaitAsync(cancellationToken);
                try
                {
                    var success = await TryClaimAndProcessFileAsync(filePath, fileProcessor, cancellationToken);
                    if (success)
                    {
                        processedFiles.Add(filePath);
                    }
                }
                finally
                {
                    semaphore.Release();
                }
            });

            await Task.WhenAll(tasks);

            var processedList = processedFiles.ToList();
            _logger.LogInformationWithCorrelation(
                "Cache-only coordination completed. Processed: {ProcessedCount}/{TotalCount} files",
                processedList.Count, allFiles.Count);

            return processedList;
        }
        catch (Exception ex)
        {
            _logger.LogErrorWithCorrelation(ex,
                "Error during cache-only coordination in directory: {DirectoryPath}",
                directoryPath);
            throw;
        }
    }

    private async Task<bool> TryClaimAndProcessFileAsync(
        string filePath,
        Func<string, Task> fileProcessor,
        CancellationToken cancellationToken)
    {
        var fileName = Path.GetFileName(filePath);
        var claimKey = $"file-claim:{fileName}";
        var claimValue = CreateClaimValue(_podId, DateTime.UtcNow);
        var claimTimeout = TimeSpan.FromMinutes(DEFAULT_CLAIM_TIMEOUT_MINUTES);

        try
        {
            // Try to claim the file atomically
            var previousClaim = await _cacheService.PutIfAbsentAsync(FILE_CLAIMS_MAP, claimKey, claimValue, claimTimeout);
            
            if (previousClaim != null)
            {
                // File already claimed by another pod
                _logger.LogDebugWithCorrelation(
                    "File already claimed by another pod: {FileName}. Pod: {PodId}", fileName, _podId);
                return false;
            }

            _logger.LogDebugWithCorrelation(
                "Successfully claimed file: {FileName}. Pod: {PodId}", fileName, _podId);

            try
            {
                // Process the file using the provided processor function
                await fileProcessor(filePath);
                
                // For file-consuming modes, track in cache only (no file system operations)
                await TrackProcessedFileInCacheAsync(filePath);
                
                _logger.LogInformationWithCorrelation(
                    "Successfully processed file (cache-only tracking): {FilePath}. Pod: {PodId}",
                    filePath, _podId);
                
                return true;
            }
            finally
            {
                // Always release the claim
                try
                {
                    await _cacheService.RemoveAsync(FILE_CLAIMS_MAP, claimKey);
                    _logger.LogDebugWithCorrelation(
                        "Released claim for file: {FileName}. Pod: {PodId}", fileName, _podId);
                }
                catch (Exception releaseEx)
                {
                    _logger.LogWarningWithCorrelation(releaseEx,
                        "Failed to release claim for file: {FileName}. Pod: {PodId}", fileName, _podId);
                }
            }
        }
        catch (Exception ex)
        {
            _logger.LogErrorWithCorrelation(ex,
                "Error processing file: {FileName}. Pod: {PodId}", fileName, _podId);
            return false;
        }
    }

    private async Task TrackProcessedFileInCacheAsync(string filePath)
    {
        try
        {
            var fileName = Path.GetFileName(filePath);
            var trackingKey = $"processed:{fileName}";
            var trackingValue = CreateTrackingValue(_podId, DateTime.UtcNow, filePath);
            var trackingTimeout = TimeSpan.FromHours(DEFAULT_TRACKING_HOURS);

            await _cacheService.SetAsync(PROCESSED_FILES_MAP, trackingKey, trackingValue, trackingTimeout);
            
            _logger.LogDebugWithCorrelation(
                "Tracked processed file in cache: {FileName}. Pod: {PodId}", fileName, _podId);
        }
        catch (Exception ex)
        {
            _logger.LogWarningWithCorrelation(ex,
                "Failed to track processed file in cache: {FilePath}. Pod: {PodId}", filePath, _podId);
            // Don't throw - this is just tracking, not critical for processing
        }
    }

    private static string CreateClaimValue(string podId, DateTime timestamp)
    {
        return $"{podId}:{timestamp:yyyy-MM-ddTHH:mm:ss.fffZ}";
    }

    private static string CreateTrackingValue(string podId, DateTime timestamp, string filePath)
    {
        return $"{podId}:{timestamp:yyyy-MM-ddTHH:mm:ss.fffZ}:{filePath}";
    }

    public string GetStrategyDescription()
    {
        return $"Cache-only coordination for {ProcessingMode} mode - no file system operations, cache tracking only";
    }
}
