package com.quickcart.fs;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;

/**
 * Pure-Java Windows local filesystem shim for PySpark local development
 * when winutils.exe / hadoop.dll / HADOOP_HOME are not installed.
 */
public class NoPermissionRawLocalFileSystem extends RawLocalFileSystem {

    @Override
    protected boolean mkOneDirWithMode(Path p, File p2f, FsPermission permission) throws IOException {
        if (p2f.exists()) {
            return false;
        }
        return p2f.mkdir();
    }

    @Override
    public void setPermission(Path p, FsPermission permission) throws IOException {
        // No-op on Windows local dev without winutils.exe
    }

    @Override
    public void setOwner(Path p, String username, String groupname) throws IOException {
        // No-op on Windows local dev without winutils.exe
    }

    @Override
    public FileStatus[] listStatus(Path f) throws FileNotFoundException, IOException {
        File localf = pathToFile(f);
        if (!localf.exists()) {
            throw new FileNotFoundException("File " + f + " does not exist");
        }
        Path qf = makeQualified(f);
        if (localf.isFile()) {
            return new FileStatus[] { toSimpleFileStatus(localf, qf) };
        }
        File[] files = localf.listFiles();
        if (files == null) {
            return new FileStatus[0];
        }
        List<FileStatus> results = new ArrayList<>(files.length);
        for (File child : files) {
            results.add(toSimpleFileStatus(child, new Path(qf, child.getName())));
        }
        return results.toArray(new FileStatus[0]);
    }

    @Override
    public FileStatus getFileStatus(Path f) throws IOException {
        File localf = pathToFile(f);
        if (!localf.exists()) {
            throw new FileNotFoundException("File " + f + " does not exist");
        }
        return toSimpleFileStatus(localf, makeQualified(f));
    }

    private FileStatus toSimpleFileStatus(File file, Path qualified) {
        long length = file.isDirectory() ? 0L : file.length();
        boolean isDir = file.isDirectory();
        FsPermission perm = isDir ? FsPermission.getDirDefault() : FsPermission.getFileDefault();
        return new FileStatus(
            length,
            isDir,
            1,
            getDefaultBlockSize(qualified),
            file.lastModified(),
            file.lastModified(),
            perm,
            System.getProperty("user.name", "user"),
            "users",
            qualified
        );
    }
}
