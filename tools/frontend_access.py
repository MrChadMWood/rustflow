"""Bounded syscall-entry policy for public frontend and detector reference probes.

This is observation/intervention tooling, never a product sandbox or authority.
Reference probes use the same detector but cannot claim native parser evidence.
"""
import os
from pathlib import Path

NETWORK={'socket','socketpair','connect','accept','accept4','bind','listen','sendto','recvfrom','sendmsg','recvmsg','sendmmsg','recvmmsg','shutdown','getsockname','getpeername','getsockopt','setsockopt'}
CREATION={'clone','clone3','fork','vfork'}
PATH0={'open','creat','stat','lstat','access','readlink','statfs','chdir','unlink','mkdir','rmdir','truncate'}
PATH1={'openat','openat2','newfstatat','faccessat','faccessat2','readlinkat','statx','unlinkat','mkdirat'}
MULTIPATH={'rename':[(None,0),(None,1)],'link':[(None,0),(None,1)],'symlink':[(None,1)],'renameat':[(0,1),(2,3)],'renameat2':[(0,1),(2,3)],'linkat':[(0,1),(2,3)],'symlinkat':[(1,2)]}
INDIRECT={'io_uring_setup','io_uring_enter','io_uring_register','open_by_handle_at','name_to_handle_at','ptrace','bpf','setns','mount','pivot_root','chroot'}


class PolicyFailure(Exception):pass


class AccessPolicy:
    def __init__(self,protected_root,*,subject_kind,image_identity,namespace_identity):
        self.root=Path(protected_root).absolute()
        if self.root!=self.root.resolve() or not self.root.is_dir():raise ValueError('PROTECTED_ROOT_NOT_CANONICAL_DIRECTORY')
        self.kind=subject_kind;self.image=image_identity;self.namespace=namespace_identity
        self.remaining=65536;self.protected_inodes=set()
        for index,path in enumerate(self.root.iterdir()):
            if index>=16:raise ValueError('PROTECTED_INVENTORY_LIMIT')
            status=path.stat();self.protected_inodes.add((status.st_dev,status.st_ino))
        self.report=dict(policy='PUBLIC_FRONTEND_ACCESS_CANDIDATE_1',subject_kind=subject_kind,complete=False,unapproved_network_or_ipc_attempts=0,protected_path_attempts=0,parser_phase_path_attempts=0,forbidden_process_attempts=0,secondary_exec_attempts=0,indirect_attempts=0,allowed_parent_ipc_entries=0,allowed_launch_entries=0,violations=[],paths=[],syscalls_by_role={},limits=dict(path_bytes=65536,path_events=256,protected_inventory=16))

    def string(self,pid,address,peek):
        data=bytearray()
        while len(data)<4096:
            if self.remaining<=0:raise PolicyFailure('ACCESS_PATH_WORK_LIMIT')
            cursor=address+len(data)
            chunk=peek(pid,cursor,8-(cursor&7));part=chunk.split(b'\0',1)[0]
            self.remaining-=len(part)+1
            if self.remaining<0:raise PolicyFailure('ACCESS_PATH_WORK_LIMIT')
            data.extend(part)
            if b'\0' in chunk:
                try:return bytes(data).decode('utf-8')
                except UnicodeDecodeError:raise PolicyFailure('ACCESS_PATH_ENCODING')
        raise PolicyFailure('ACCESS_PATH_LENGTH_LIMIT')

    def path(self,pid,name,args,peek,role,ready,operand=None):
        directory,index=operand if operand is not None else ((None,0) if name in PATH0|{'execve'} else (0,1))
        path=self.string(pid,args[index],peek)
        base=os.readlink(f'/proc/{pid}/cwd')
        if directory is not None and not os.path.isabs(path):
            fd=int(args[directory]&0xffffffff);fd=fd if fd<2**31 else fd-2**32
            if fd!=-100:base=os.readlink(f'/proc/{pid}/fd/{fd}')
        for prefix in ('/proc/self/','/proc/thread-self/'):
            if path.startswith(prefix):path=f'/proc/{pid}/'+path[len(prefix):]
        # Preserve kernel traversal order: normalizing symlink/.. before O_PATH
        # can point at a different file. Lexical normalization is display only.
        joined=os.path.join(base,path);lexical=os.path.normpath(joined);candidate=joined;tail=[];identity=None
        for _ in range(128):
            try:handle=os.open(candidate,os.O_PATH|os.O_CLOEXEC)
            except (FileNotFoundError,NotADirectoryError):
                parent,leaf=os.path.split(candidate)
                if parent==candidate:raise PolicyFailure('ACCESS_PATH_UNRESOLVED')
                tail.insert(0,leaf);candidate=parent;continue
            try:
                canonical=os.path.join(os.readlink(f'/proc/self/fd/{handle}'),*tail)
                if not tail:
                    status=os.fstat(handle);identity=(status.st_dev,status.st_ino)
            finally:os.close(handle)
            break
        else:raise PolicyFailure('ACCESS_PATH_PARENT_LIMIT')
        self.remaining-=len(os.fsencode(lexical))+len(os.fsencode(canonical))+64
        if self.remaining<0 or len(self.report['paths'])>=256:raise PolicyFailure('ACCESS_PATH_WORK_LIMIT')
        protected=canonical==str(self.root) or canonical.startswith(str(self.root)+'/') or identity in self.protected_inodes
        self.report['paths'].append(dict(pid=pid,role=role,syscall=name,after_ready=ready,path=path,resolved_lexical=lexical,resolved_local=canonical,protected=protected))
        return protected,identity

    def entry(self,pid,role,name,args,*,peek,ready,control_fd,root_launches):
        counts=self.report['syscalls_by_role'].setdefault(role,{})
        counts[name]=counts.get(name,0)+1
        reason=None;counter=None
        if name in NETWORK:
            private_pair=role=='ROOT' and name=='socketpair' and args[0]==1 and args[1]&0xf==1 and args[2]==0 and control_fd is None
            private_channel=(role=='ROOT' and args[0]==control_fd or role=='HELPER' and args[0]==1) and name not in {'socket','socketpair','connect','accept','accept4','bind','listen'}
            if private_pair or private_channel:self.report['allowed_parent_ipc_entries']+=1
            else:reason='UNAPPROVED_NETWORK_OR_IPC_ENTRY';counter='unapproved_network_or_ipc_attempts'
        elif name in CREATION:
            if role=='ROOT' and control_fd is not None and root_launches==0:self.report['allowed_launch_entries']+=1
            else:reason='UNAPPROVED_PROCESS_ENTRY';counter='forbidden_process_attempts'
        elif name in {'execve','execveat'}:
            if role not in {'BOOTSTRAP','LAUNCHER_SETUP','NAMESPACE_LAUNCHER'}:
                reason='SECONDARY_EXEC_ENTRY';counter='secondary_exec_attempts'
            else:
                protected,identity=self.path(pid,name,args,peek,role,ready)
                expected=self.namespace if role=='LAUNCHER_SETUP' else self.image
                if protected:reason='PROTECTED_PATH_ENTRY';counter='protected_path_attempts'
                elif identity!=expected:reason='UNAPPROVED_EXEC_IMAGE';counter='secondary_exec_attempts'
        elif name in PATH0|PATH1|MULTIPATH.keys():
            protected=False
            for operand in MULTIPATH.get(name,[None]):
                guarded,_=self.path(pid,name,args,peek,role,ready,operand);protected|=guarded
            if protected:reason='PROTECTED_PATH_ENTRY';counter='protected_path_attempts'
            elif ready and role in {'ROOT','HELPER','REFERENCE_PARSER'}:reason='PARSER_PHASE_PATH_ENTRY';counter='parser_phase_path_attempts'
        elif name in INDIRECT or name=='unshare' and role!='NAMESPACE_LAUNCHER':reason='INDIRECT_ACCESS_ENTRY';counter='indirect_attempts'
        if reason:
            self.report[counter]+=1;self.report['violations'].append(dict(pid=pid,role=role,syscall=name,reason=reason,after_ready=ready,address_family=args[0] if name in {'socket','socketpair'} else None,intervention='STOPPED_AT_ENTRY_BEFORE_EXECUTION'))
        return reason
