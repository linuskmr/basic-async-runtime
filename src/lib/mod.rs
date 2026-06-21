//! A basic, experimental async runtime implemented using epoll for exploring async Rust runtimes. Do not use in production!

use futures::task::{ArcWake, waker_ref};
use nix::{poll::PollTimeout, sys::epoll::EpollEvent};
use std::{
	collections::{HashSet, VecDeque},
	hash::{Hash, Hasher},
	os::{self, fd::AsRawFd},
	pin::Pin,
	sync::{Arc, Mutex},
	task::{Context, Poll, Waker},
};

pub mod net;

thread_local! {
	pub static RUNTIME: Arc<Mutex<Runtime>> = Runtime::new();
}

/// Manages the execution of asynchronous tasks.
///
/// This includes scheduling runnable tasks, waiting for IO events to unblock blocked tasks, and providing an interface for tasks to register themselves to be woken up when certain IO events occur.
pub struct Runtime {
	/// Tasks that can make progress now and can be polled.
	runnable: VecDeque<Arc<Task>>,
	/// Tasks waiting for IO to make progress. Eventually, they will be woken up and are scheduled for execution by being moved to the `runnable` queue.
	waiting: HashSet<Arc<Task>>,
	/// Counter to generate unique task IDs for debugging and bookkeeping purposes.
	task_id_counter: u64,
	/// Used to wait for IO events that tasks are blocked on.
	epoll: nix::sys::epoll::Epoll,
}

impl Runtime {
	fn new() -> Arc<Mutex<Self>> {
		Arc::new(Mutex::new(Self {
			runnable: VecDeque::new(),
			waiting: HashSet::new(),
			task_id_counter: 0,
			epoll: nix::sys::epoll::Epoll::new(nix::sys::epoll::EpollCreateFlags::empty()).unwrap(),
		}))
	}

	/// Adds the `future` to the runnable queue. This does not start executing the `future` immediately, but only when [`Runtime::run()`] is called.
	pub fn spawn(arc_self: Arc<Mutex<Self>>, future: impl Future<Output = ()> + Send + 'static) {
		let task_id = {
			let mut task_id_counter = arc_self.lock().unwrap();
			let task_id = task_id_counter.task_id_counter;
			task_id_counter.task_id_counter += 1;
			task_id
		};
		let task = Arc::new(Task {
			id: task_id,
			future: Mutex::new(Box::pin(future)),
			runtime: Arc::clone(&arc_self),
		});

		arc_self.lock().unwrap().runnable.push_back(task);
	}

	/// Runs the runtime loop, which continuously polls runnable tasks and waits for IO events to unblock blocked tasks until all tasks have completed.
	pub fn run(arc_self: Arc<Mutex<Self>>) {
		loop {
			if Self::is_finished(Arc::clone(&arc_self)) {
				break;
			}
			Self::poll_runnable_tasks(Arc::clone(&arc_self));

			if Self::is_finished(Arc::clone(&arc_self)) {
				break;
			}
			Self::wakeup_tasks_on_io_events(Arc::clone(&arc_self));
		}
	}

	fn is_finished(arc_self: Arc<Mutex<Self>>) -> bool {
		let self_ = arc_self.lock().unwrap();
		self_.runnable.is_empty() && self_.waiting.is_empty()
	}

	/// Tries to make progress on all tasks in the `runnable` queue by polling them.
	fn poll_runnable_tasks(arc_self: Arc<Mutex<Self>>) {
		loop {
			log::debug!("Polling next runnable task");
			let Some(task) = arc_self.lock().unwrap().runnable.pop_front() else {
				break;
			};
			log::debug!("Polling task {}", task.id);
			Runtime::poll_task(Arc::clone(&arc_self), task);
		}
	}

	/// Try to make progress on the `task` by polling its future.
	fn poll_task(arc_self: Arc<Mutex<Self>>, task: Arc<Task>) {
		let waker = waker_ref(&task);
		let mut context = Context::from_waker(&waker);
		let mut future = task.future.lock().unwrap();

		match future.as_mut().poll(&mut context) {
			Poll::Ready(()) => {
				log::debug!("Task {} completed", task.id);
				arc_self.lock().unwrap().waiting.remove(&task);
			}
			Poll::Pending => {
				log::debug!("Task {} is pending", task.id);
				arc_self.lock().unwrap().waiting.insert(Arc::clone(&task));
				// Task is responsible for having registered itself at the waker to be re-scheduled when the future can make progress
			}
		}
	}

	/// Waits for IO events and wakes up tasks that are blocked on those IO events.
	fn wakeup_tasks_on_io_events(arc_self: Arc<Mutex<Self>>) {
		log::debug!("Waiting for IO events");
		let mut events = [EpollEvent::empty(); 16];
		let read_events_len = arc_self
			.lock()
			.unwrap()
			.epoll
			.wait(&mut events, PollTimeout::NONE)
			.unwrap();
		log::debug!("{} IO events are ready", read_events_len);
		let ready_events = &events[..read_events_len];
		for event in ready_events {
			let wakeup_data_ptr = event.data() as *mut WakeupData;
			let wakeup_data = unsafe { Box::from_raw(wakeup_data_ptr) };
			log::debug!("Wake task waiting for fd {}", wakeup_data.fd.as_raw_fd());
			// TODO: Should not be needed because we register the fd with the `nix::sys::epoll::EpollFlags::EPOLLONESHOT` flag
			arc_self
				.lock()
				.unwrap()
				.epoll
				.delete(wakeup_data.fd)
				.unwrap();
			wakeup_data.waker.wake_by_ref();
			log::debug!("Finished processing IO event");
		}
	}

	/// Register a task to be woken up by the `waker` when the file descriptor `fd` is ready for the specified `operations`.
	fn register_task_wakeup(
		arc_self: Arc<Mutex<Self>>,
		fd: os::fd::BorrowedFd,
		operations: nix::sys::epoll::EpollFlags,
		waker: Waker,
	) {
		let wakeup_data = Box::new(WakeupData { fd, waker });
		// SAFETY: Passed as a raw pointer to epoll, and is dropped later when the task is woken up again by [`Self::wakeup_tasks_on_io_events`].
		let wakeup_data = Box::leak(wakeup_data);

		log::debug!(
			"Registering {:?} for fd {} on {:?}",
			operations,
			fd.as_raw_fd(),
			arc_self.try_lock().is_ok(),
		);
		arc_self
			.lock()
			.unwrap()
			.epoll
			.add(
				fd,
				nix::sys::epoll::EpollEvent::new(
					operations | nix::sys::epoll::EpollFlags::EPOLLONESHOT,
					wakeup_data as *mut _ as u64,
				),
			)
			.unwrap();
	}
}


/// User data passed to epoll when registering an event that is returned when the event is triggered, so that the corresponding task can be woken up.
struct WakeupData<'a> {
	fd: os::fd::BorrowedFd<'a>,
	waker: Waker,
}

/// Wrapper for a future executed by the [`Runtime`].
/// 
/// Created by [`Runtime::spawn()`].
struct Task {
	id: u64,
	future: Mutex<Pin<Box<dyn Future<Output = ()> + Send>>>,
	runtime: Arc<Mutex<Runtime>>,
}

impl ArcWake for Task {
	fn wake_by_ref(arc_self: &Arc<Self>) {
		// Wake task by inserting it into the runnable queue
		log::debug!("Task {} woken up", arc_self.id);
		arc_self
			.runtime
			.lock()
			.unwrap()
			.runnable
			.push_back(Arc::clone(arc_self));
	}
}

impl PartialEq for Task {
	fn eq(&self, other: &Self) -> bool {
		self.id == other.id
	}
}

impl Eq for Task {}

impl Hash for Task {
	fn hash<H: Hasher>(&self, state: &mut H) {
		self.id.hash(state);
	}
}
