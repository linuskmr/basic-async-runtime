//! Asynchronous network operations implemented for the [`Runtime`] and the epoll API.

use std::{
	os::fd::{AsFd, AsRawFd},
	pin::Pin,
	sync::Arc,
	task::{Context, Poll},
};

use crate::{RUNTIME, Runtime};

/// Send `data` to the socket represented by `fd`.
pub async fn async_send<'a>(fd: std::os::fd::BorrowedFd<'a>, data: &[u8]) -> i32 {
	struct AsyncSendOp<'a> {
		data: &'a [u8],
		fd: std::os::fd::BorrowedFd<'a>,
		write_interest_registrated: bool,
	}

	impl<'a> Future for AsyncSendOp<'a> {
		type Output = i32;

		fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
			if !self.write_interest_registrated {
				Runtime::register_task_wakeup(
					RUNTIME.with(Arc::clone),
					self.fd.as_fd(),
					nix::sys::epoll::EpollFlags::EPOLLOUT,
					cx.waker().clone(),
				);
				self.get_mut().write_interest_registrated = true;
				return Poll::Pending;
			}

			match nix::sys::socket::send(
				self.fd.as_fd().as_raw_fd(),
				self.data,
				nix::sys::socket::MsgFlags::MSG_DONTWAIT,
			) {
				Ok(bytes_written) => Poll::Ready(bytes_written as i32),
				Err(nix::errno::Errno::EWOULDBLOCK) => {
					Runtime::register_task_wakeup(
						RUNTIME.with(Arc::clone),
						self.fd.as_fd(),
						nix::sys::epoll::EpollFlags::EPOLLOUT,
						cx.waker().clone(),
					);
					Poll::Pending
				}
				Err(_errno) => Poll::Ready(/*TODO: Return io::Result<i32> instead*/ -1),
			}
		}
	}

	AsyncSendOp {
		data,
		fd,
		write_interest_registrated: false,
	}
	.await
}

/// Receive `data` from the socket represented by `fd`.
pub async fn async_recv<'a>(fd: std::os::fd::BorrowedFd<'a>, data: &mut [u8]) -> i32 {
	struct AsyncRecvOp<'a> {
		data: &'a mut [u8],
		fd: std::os::fd::BorrowedFd<'a>,
		read_interest_registrated: bool,
	}

	impl<'a> Future for AsyncRecvOp<'a> {
		type Output = i32;

		fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
			if !self.read_interest_registrated {
				Runtime::register_task_wakeup(
					RUNTIME.with(Arc::clone),
					self.fd.as_fd(),
					nix::sys::epoll::EpollFlags::EPOLLIN,
					cx.waker().clone(),
				);
				self.get_mut().read_interest_registrated = true;
				return Poll::Pending;
			}

			match nix::sys::socket::recv(
				self.fd.as_fd().as_raw_fd(),
				self.data,
				nix::sys::socket::MsgFlags::MSG_DONTWAIT,
			) {
				Ok(bytes_read) => Poll::Ready(bytes_read as i32),
				Err(nix::errno::Errno::EWOULDBLOCK) => {
					Runtime::register_task_wakeup(
						RUNTIME.with(Arc::clone),
						self.fd.as_fd(),
						nix::sys::epoll::EpollFlags::EPOLLIN,
						cx.waker().clone(),
					);
					Poll::Pending
				}
				Err(_errno) => Poll::Ready(/*TODO: Return io::Result<i32> instead*/ -1),
			}
		}
	}

	AsyncRecvOp {
		data,
		fd,
		read_interest_registrated: false,
	}
	.await
}
