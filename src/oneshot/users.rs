use anyhow::{Context, Result, ensure};
use bairelay_neolink_core::bc_protocol::CameraDriver;

use super::output::{Outcome, UserChange, UserInfo};

#[derive(Debug, Clone, Copy)]
pub enum UserType {
	User,
	Administrator,
}

impl UserType {
	fn level(self) -> u8 {
		match self {
			UserType::User => 0,
			UserType::Administrator => 1,
		}
	}
}

#[derive(Debug, Clone)]
pub enum Action {
	List,
	Add {
		name: String,
		password: String,
		user_type: UserType,
	},
	Password {
		name: String,
		password: String,
	},
	Delete {
		name: String,
	},
}

/// Some cameras do not answer a change of the list, so only the list shows whether they made it.
async fn is_listed(cam: &dyn CameraDriver, name: &str) -> Result<bool> {
	let list = cam.get_users().await;
	let list = list.context("the change was sent, but get_users failed")?;
	let users = list
		.user_list
		.context("the change was sent, but the camera listed no users")?;
	Ok(users.iter().any(|user| user.user_name == name))
}

pub async fn run(cam: &dyn CameraDriver, action: Action) -> Result<Outcome> {
	match action {
		Action::List => {
			let list = cam.get_users().await.context("get_users failed")?;
			let users = list
				.user_list
				.unwrap_or_default()
				.into_iter()
				.map(|u| UserInfo {
					name: u.user_name,
					level: u.user_level,
				})
				.collect();
			Ok(Outcome::UsersList { users })
		}
		Action::Add {
			name,
			password,
			user_type,
		} => {
			cam.add_user(name.clone(), password, user_type.level())
				.await
				.context("add_user failed")?;
			ensure!(
				is_listed(cam, &name).await?,
				"the camera does not list user '{name}' after the change"
			);
			Ok(Outcome::UserChanged {
				name,
				action: UserChange::Added,
			})
		}
		Action::Password { name, password } => {
			cam.modify_user(name.clone(), password)
				.await
				.context("modify_user failed")?;
			Ok(Outcome::UserChanged {
				name,
				action: UserChange::PasswordChanged,
			})
		}
		Action::Delete { name } => {
			cam.delete_user(name.clone())
				.await
				.context("delete_user failed")?;
			ensure!(
				!is_listed(cam, &name).await?,
				"the camera still lists user '{name}' after the change"
			);
			Ok(Outcome::UserChanged {
				name,
				action: UserChange::Deleted,
			})
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use bairelay_neolink_core::bc::xml::{User, UserList};
	use bairelay_neolink_core::bc_protocol::{FakeCamera, FakeCameraBuilder};
	use std::sync::Arc;

	fn user(name: &str, level: u8) -> User {
		User {
			user_name: name.into(),
			user_level: level,
			user_set_state: "none".into(),
			password: None,
			user_id: None,
			login_state: None,
		}
	}

	/// A camera that lists `names`, whatever it was asked to change
	fn camera_with(names: Option<&'static [&'static str]>) -> Arc<FakeCamera> {
		let users = move || {
			Ok(UserList {
				user_list: names.map(|names| names.iter().map(|name| user(name, 1)).collect()),
				..Default::default()
			})
		};
		FakeCameraBuilder::new().with_users(users).build()
	}

	#[tokio::test]
	async fn a_change_that_the_camera_does_not_list_is_an_error() {
		let add = || Action::Add {
			name: "new".into(),
			password: "pw".into(),
			user_type: UserType::User,
		};
		let delete = || Action::Delete { name: "new".into() };
		for (action, names) in [
			(add(), Some(&["admin"][..])),
			(delete(), Some(&["admin", "new"])),
			(delete(), None),
		] {
			let row = format!("{action:?}, {names:?}");
			let outcome = run(&*camera_with(names), action).await;
			assert!(outcome.is_err(), "{row}: {outcome:?}");
		}
	}

	#[tokio::test]
	async fn users_list_maps_records() {
		let fake = FakeCameraBuilder::new()
			.with_users(|| {
				Ok(UserList {
					user_list: Some(vec![user("admin", 1), user("viewer", 0)]),
					..Default::default()
				})
			})
			.build();
		let outcome = run(&*fake, Action::List).await.unwrap();
		let Outcome::UsersList { users } = outcome else {
			panic!("wrong variant");
		};
		assert_eq!(users.len(), 2);
		assert_eq!(users[0].name, "admin");
		assert_eq!(users[0].level, 1);
		assert_eq!(users[1].name, "viewer");
		assert_eq!(users[1].level, 0);
	}

	#[tokio::test]
	async fn users_add_records_call_and_returns_added_action() {
		for (user_type, level) in [(UserType::User, 0), (UserType::Administrator, 1)] {
			let fake = camera_with(Some(&["admin", "new"]));
			let add = Action::Add {
				name: "new".into(),
				password: "pw".into(),
				user_type,
			};
			assert_eq!(
				run(&*fake, add).await.unwrap(),
				Outcome::UserChanged {
					name: "new".into(),
					action: UserChange::Added,
				}
			);
			assert_eq!(
				*fake.calls().add_user.lock().unwrap(),
				[("new".to_string(), "pw".to_string(), level)]
			);
		}
	}

	#[tokio::test]
	async fn users_password_records_call() {
		let fake = FakeCameraBuilder::new().build();
		let outcome = run(
			&*fake,
			Action::Password {
				name: "u".into(),
				password: "p".into(),
			},
		)
		.await
		.unwrap();
		assert_eq!(
			outcome,
			Outcome::UserChanged {
				name: "u".into(),
				action: UserChange::PasswordChanged,
			}
		);
		assert_eq!(
			*fake.calls().modify_user.lock().unwrap(),
			vec![("u".to_string(), "p".to_string())]
		);
	}

	#[tokio::test]
	async fn users_delete_records_call() {
		let fake = camera_with(Some(&["admin"]));
		let outcome = run(
			&*fake,
			Action::Delete {
				name: "gone".into(),
			},
		)
		.await
		.unwrap();
		assert_eq!(
			outcome,
			Outcome::UserChanged {
				name: "gone".into(),
				action: UserChange::Deleted,
			}
		);
		assert_eq!(
			*fake.calls().delete_user.lock().unwrap(),
			vec!["gone".to_string()]
		);
	}
}
