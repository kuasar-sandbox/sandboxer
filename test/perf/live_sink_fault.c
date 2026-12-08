// Native qualification only: expose ordinary files through an uncached FUSE
// mount. Delay carrier writes, or exhaust a dedicated tmpfs after admission.
// No product hooks, flush calls, or synthetic successful writes are used.
#define FUSE_USE_VERSION 31
#define _GNU_SOURCE
#include <fuse3/fuse.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/statvfs.h>
#include <unistd.h>
static char root[PATH_MAX];
static unsigned delay_us;
static int fill_disk, filled;
static unsigned long long delayed_writes, delayed_bytes;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static void path(char *out, const char *p) {
    size_t a=strlen(root),b=strlen(p); if(a+b>=PATH_MAX)abort();
    memcpy(out,root,a);memcpy(out+a,p,b+1);
}
static int result(int n) { return n < 0 ? -errno : n; }
static int attr(const char *p, struct stat *st, struct fuse_file_info *fi) {
    char b[PATH_MAX]; path(b,p); return result(fi ? fstat(fi->fh,st) : lstat(b,st));
}
static int open_file(const char *p, struct fuse_file_info *fi) {
    char b[PATH_MAX]; path(b,p); int fd=open(b,fi->flags); if(fd<0)return -errno;
    fi->fh=fd; fi->direct_io=1; return 0;
}
static int create(const char *p, mode_t mode, struct fuse_file_info *fi) {
    char b[PATH_MAX]; path(b,p); int fd=open(b,fi->flags,mode); if(fd<0)return -errno;
    fi->fh=fd; fi->direct_io=1; return 0;
}
static int release(const char *p, struct fuse_file_info *fi) { (void)p; return result(close(fi->fh)); }
static int read_file(const char *p,char *b,size_t n,off_t off,struct fuse_file_info *fi) {
    (void)p; return result(pread(fi->fh,b,n,off));
}
static int write_file(const char *p,const char *b,size_t n,off_t off,struct fuse_file_info *fi) {
    if(strstr(p,".partial")) {
        if(delay_us) {
            usleep(delay_us);
            pthread_mutex_lock(&lock); delayed_writes++; delayed_bytes+=n;
            if(delayed_writes%256==0) { fprintf(stderr,"delayed carrier writes=%llu bytes=%llu delay_us=%u\n",delayed_writes,delayed_bytes,delay_us);fflush(stderr); }
            pthread_mutex_unlock(&lock);
        }
        pthread_mutex_lock(&lock);
        if(fill_disk && !filled && off >= 1024*1024) {
            struct statvfs fs; char filler[PATH_MAX]; path(filler,"/pressure-filler");
            if(statvfs(root,&fs)<0)abort();
            unsigned long long free_bytes=fs.f_bavail*fs.f_frsize;
            int fd=open(filler,O_CREAT|O_EXCL|O_WRONLY,0600);
            if(fd<0 || free_bytes <= 2*1024*1024)abort();
            int e=posix_fallocate(fd,0,free_bytes-2*1024*1024);
            if(e)abort();
            close(fd); filled=1;
            fprintf(stderr,"filled dedicated tmpfs after carrier admission: %llu bytes\n",free_bytes-2*1024*1024); fflush(stderr);
        }
        pthread_mutex_unlock(&lock);
    }
    ssize_t written=pwrite(fi->fh,b,n,off);
    if(written<0 && errno==ENOSPC) { fprintf(stderr,"actual backing pwrite ENOSPC: path=%s offset=%lld bytes=%zu\n",p,(long long)off,n); fflush(stderr); }
    return result(written);
}
static int mkdir_file(const char *p,mode_t m) { char b[PATH_MAX];path(b,p);return result(mkdir(b,m)); }
static int unlink_file(const char *p) { char b[PATH_MAX];path(b,p);return result(unlink(b)); }
static int rmdir_file(const char *p) { char b[PATH_MAX];path(b,p);return result(rmdir(b)); }
static int rename_file(const char *a,const char *b,unsigned flags) { char x[PATH_MAX],y[PATH_MAX];path(x,a);path(y,b);return result(renameat2(AT_FDCWD,x,AT_FDCWD,y,flags)); }
static int chmod_file(const char *p,mode_t m,struct fuse_file_info *fi) { char b[PATH_MAX];path(b,p);return result(fi?fchmod(fi->fh,m):chmod(b,m)); }
static int truncate_file(const char *p,off_t n,struct fuse_file_info *fi) { char b[PATH_MAX];path(b,p);return result(fi?ftruncate(fi->fh,n):truncate(b,n)); }
static int statfs_file(const char *p,struct statvfs *st) { char b[PATH_MAX];path(b,p);return result(statvfs(b,st)); }
static off_t seek_file(const char *p,off_t off,int whence,struct fuse_file_info *fi) { (void)p;off_t n=lseek(fi->fh,off,whence);return n<0?-errno:n; }
static int allocate_file(const char *p,int mode,off_t off,off_t n,struct fuse_file_info *fi) { (void)p;return result(fallocate(fi->fh,mode,off,n)); }
static int list(const char *p,void *buf,fuse_fill_dir_t fill,off_t off,struct fuse_file_info *fi,enum fuse_readdir_flags flags) {
    (void)off;(void)fi;(void)flags;char b[PATH_MAX];path(b,p);DIR *d=opendir(b);if(!d)return -errno;
    struct dirent *e;while((e=readdir(d)))if(fill(buf,e->d_name,NULL,0,0))break;closedir(d);return 0;
}
int main(int argc,char **argv) {
    if(argc!=5) { fprintf(stderr,"usage: live-sink-fault BACKING MOUNT DELAY_US FILL_DISK\n");return 2; }
    if(!realpath(argv[1],root))return 2;
    delay_us=strtoul(argv[3],NULL,10);fill_disk=atoi(argv[4]);
    struct fuse_operations ops={.getattr=attr,.open=open_file,.create=create,.release=release,.read=read_file,.write=write_file,.mkdir=mkdir_file,.unlink=unlink_file,.rmdir=rmdir_file,.rename=rename_file,.chmod=chmod_file,.truncate=truncate_file,.statfs=statfs_file,.readdir=list,.lseek=seek_file,.fallocate=allocate_file};
    char *args[]={argv[0],argv[2],"-f","-o","default_permissions"};return fuse_main(5,args,&ops,NULL);
}
