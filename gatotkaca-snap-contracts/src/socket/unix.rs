//! Options of Unix sockets.

use super::options::options;

options! {
    /// Options of Unix sockets.
    UnixOption in Unix {
        /// Tell the process, user and group of the sender with what comes, in the control data (`recvmsg(2)`). A socket without a name gets one
        /// when it connects or sends. Only Linux.
        passcred(on: bool) => SO_PASSCRED, Passcred(bool = on);
        /// Tell a descriptor of the process of the sender (`pidfd`) with what comes, in the control data. Only Linux.
        passpidfd(on: bool) => SO_PASSPIDFD, Passpidfd(bool = on);
    }
}
