//! Demo of using the basic async runtime to send data to a TCP server.
//! 
//! Run a TCP server in another terminal, (i.e. `nc -lvk localhost 8080`), and then run this program to see the data being sent to the server.

use std::{
	os::fd::{AsFd, AsRawFd},
	sync::Arc,
};

use basic_async_runtime::Runtime;

fn main() -> Result<(), Box<dyn std::error::Error>> {
	env_logger::init();

	let socket = nix::sys::socket::socket(
		nix::sys::socket::AddressFamily::Inet,
		nix::sys::socket::SockType::Stream,
		nix::sys::socket::SockFlag::empty(),
		None,
	)
	.unwrap();
	let addr = nix::sys::socket::SockaddrIn::new(127, 0, 0, 1, 8080);
	nix::sys::socket::connect(socket.as_raw_fd(), &addr).unwrap();

	let runtime = basic_async_runtime::RUNTIME.with(Arc::clone);
	Runtime::spawn(Arc::clone(&runtime), async move {
		basic_async_runtime::net::async_send(socket.as_fd(), "hello\n".as_bytes()).await;
		basic_async_runtime::net::async_send(socket.as_fd(), "bye\n".as_bytes()).await;
	});
	Runtime::run(Arc::clone(&runtime));
	Ok(())
}
